#!/usr/bin/env python3
"""
Task 2 - Extended Evaluation Suite (13-switch, 14-host Clos fabric, adaptive SDN controller, 14 scenarios)
========================================================================================
Runs against Mininet + ONOS 2.7. Needs root:   sudo python3 run_experiments.py [--only a,b] [--quick]

Scenario matrix (category -> purpose):
  SUCCESS  baseline_2eleph   scheduler OFF, 2 x elephants              -> mice latency collapses (problem statement)
  SUCCESS  sdn_2eleph        scheduler ON,  2 x elephants              -> mice stay < 10 ms (paper's claim)
  SUCCESS  baseline_6eleph   scheduler OFF, 6 x elephants across pods
  SUCCESS  sdn_6eleph        scheduler ON,  6 x elephants              -> multi-path least-loaded demotion at scale
  SUCCESS  sdn_mixed         scheduler ON,  3 elephants + medium flows + RPC mice (flow-completion time)
  BOUNDARY swarm_fixed       fixed 2 MB threshold vs 30 sub-threshold flows        -> FAILS (SLA breached)
  BOUNDARY swarm_adaptive    same swarm, adaptive threshold + top-K shedding       -> mitigated
  BOUNDARY bulk_overload     8 elephants oversubscribe the bulk plane              -> mice safe, elephants slowed
  BOUNDARY link_failure      bulk trunk PB1-PB2 fails mid-transfer                 -> reroute via bulk core
  SWEEP    thr_0.5 .. thr_10 threshold sweep: detection delay vs false-positive demotions vs mice P95

Outputs (results_v2/<scenario>/): metrics.json, mice_latency.csv, rpc.json, telemetry.csv, events.json;
plus results_v2/all_metrics.json and summary.txt. (Per-probe rtt_*.csv and per-generator flows_*.json are temporary:
they are merged into mice_latency.csv / metrics.json and then deleted.)
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time

from mininet.log import info, setLogLevel

from dc_fabric import build_network, claim_mininet, release_mininet
from flow_scheduler import ElephantFlowScheduler, OnosClient
from topo_meta import topology_meta

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
TRAFFIC_GEN = os.path.join(SCRIPT_DIR, "traffic_gen.py")
RTT_PROBE = os.path.join(SCRIPT_DIR, "rtt_probe.py")
RESULTS_DIR = os.path.join(SCRIPT_DIR, "results_v2")
LIVE_DIR = os.path.join(SCRIPT_DIR, "live")
SLA_MS = 10.0
PING_INTERVAL = 0.2

# Hosts (fabric, 14): h1-h2 @L1, h3-h4 @L2 (pod 1) | h5-h6 @L3, h7-h8 @L4 (pod 2) | h9-h10 @L5, h11-h12 @L6 (pod 3)
# | h13-h14 storage servers @ border leaf. Only inter-pod pairs are used, because intra-pod paths tie in hop count
# between the express and bulk plane. Mice probes (ICMP) and RPC mice: (src, dst)
PINGS = [("h1", "h5"), ("h3", "h9"), ("h7", "h11"), ("h13", "h2")]
RPC = ("h4", "h10")

# Elephants share racks (and uplinks) with the mice endpoints. (src, dst)
ELEPHANTS = {
    "e1": ("h2", "h6"),
    "e2": ("h4", "h10"),
    "e3": ("h8", "h12"),
    "e4": ("h14", "h5"),
    "e5": ("h6", "h2"),
    "e6": ("h10", "h3"),
    "e7": ("h12", "h7"),
    "e8": ("h5", "h14"),
}


def eleph(names):
    return [dict(kind="elephant", label=n, src=ELEPHANTS[n][0], dst=ELEPHANTS[n][1],
                 base_port=5000 + 100 * i, n=1, stagger=0.0) for i, n in enumerate(names)]


def swarm(per_pair, mb):
    return [
        dict(kind="swarm", label="swarmA", src="h2", dst="h6", base_port=5200, n=per_pair, size_mb=mb, stagger=0.4),
        dict(kind="swarm", label="swarmB", src="h4", dst="h10", base_port=5300, n=per_pair, size_mb=mb, stagger=0.4),
    ]


def mediums(n, mb, stagger):
    return [dict(kind="medium", label="med", src="h8", dst="h12", base_port=5500, n=n, size_mb=mb, stagger=stagger)]


def sched(threshold=2.0, adaptive=False, enabled=True, meter=False):
    return dict(enabled=enabled, threshold_mb=threshold, adaptive=adaptive, meter=meter)


def build_scenarios(elephant_mb, swarm_per_pair, swarm_mb):
    S = {}

    def add(name, cat, desc, scheduler, workload, rpc=False, link_fail=None):
        for w in workload:
            if w["kind"] == "elephant":
                w["size_mb"] = elephant_mb
        S[name] = dict(name=name, category=cat, desc=desc, scheduler=scheduler, workload=workload,
                       rpc=rpc, link_fail=link_fail)

    add("baseline_2eleph", "success", "No scheduler (ONOS shortest-path only), 2 elephants",
        sched(enabled=False), eleph(["e1", "e2"]))
    add("sdn_2eleph", "success", "Proactive scheduler (2 MB), 2 elephants",
        sched(2.0), eleph(["e1", "e2"]))
    add("baseline_6eleph", "success", "No scheduler, 6 simultaneous elephants across the 3 pods and the border leaf",
        sched(enabled=False), eleph(["e1", "e2", "e3", "e4", "e5", "e6"]))
    add("sdn_6eleph", "success", "Proactive scheduler, 6 simultaneous elephants spread over the bulk plane",
        sched(2.0), eleph(["e1", "e2", "e3", "e4", "e5", "e6"]))
    add("sdn_mixed", "success", "Scheduler ON: 3 elephants + 6 medium flows + RPC mice (FCT)",
        sched(2.0), eleph(["e1", "e2", "e3"]) + mediums(6, 0.8, 1.0), rpc=True)
    add("swarm_fixed", "boundary", "Fixed 2 MB threshold vs sub-threshold swarm (30 x %.1f MB)" % swarm_mb,
        sched(2.0), swarm(swarm_per_pair, swarm_mb))
    add("swarm_adaptive", "boundary", "Adaptive threshold + top-K shedding vs the same swarm",
        sched(2.0, adaptive=True), swarm(swarm_per_pair, swarm_mb))
    add("bulk_overload", "boundary", "8 elephants oversubscribe the bulk plane (mice protected, elephants slowed)",
        sched(2.0), eleph(["e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"]))
    add("link_failure", "boundary", "Bulk trunk PB1-PB2 fails 8 s in (alternate path via PB3/BC -> reroute), restored 10 s later",
        sched(2.0), eleph(["e1", "e2", "e3"]), link_fail=dict(a="s9", b="s10", at=8.0, restore_after=10.0))
    for thr in (0.5, 1.0, 2.0, 5.0, 10.0):
        wl = eleph(["e1", "e2"]) + mediums(12, 1.2, 0.5)
        add(f"thr_{thr:g}", "sweep", f"Threshold sweep: {thr:g} MB (2 elephants + 12 x 1.2 MB medium flows)",
            sched(thr), wl)
    return S


# ----------------------------------------------------------------------------------------------
def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return s[f] + (s[c] - s[f]) * (k - f)


def wait_for_onos_ready(client, expected_switches=13, expected_links=44, timeout_s=35):
    t0 = time.monotonic()
    last_err = None
    while time.monotonic() - t0 < timeout_s:
        try:
            devs = [d for d in client.get("/devices").get("devices", []) if d.get("available")]
            links = [l for l in client.get("/links").get("links", []) if l.get("state") == "ACTIVE"]
            if len(devs) >= expected_switches and len(links) >= expected_links:
                info(f"*** ONOS ready: {len(devs)} switches, {len(links)} active directed links.\n")
                return True
            info(f"*** Waiting on ONOS discovery: switches={len(devs)}/{expected_switches}, links={len(links)}/{expected_links}\n")
        except Exception as exc:
            if str(exc) != last_err:
                info(f"*** [WARN] ONOS poll error: {exc}\n")
                last_err = str(exc)
        time.sleep(1.5)
    return False


def stats(vals):
    if not vals:
        return {}
    diffs = [abs(vals[i] - vals[i - 1]) for i in range(1, len(vals))]
    return {
        "count": len(vals),
        "mean_ms": round(statistics.mean(vals), 2),
        "p50_ms": round(percentile(vals, 50), 2),
        "p95_ms": round(percentile(vals, 95), 2),
        "p99_ms": round(percentile(vals, 99), 2),
        "max_ms": round(max(vals), 2),
        "jitter_ms": round(statistics.mean(diffs), 2) if diffs else 0.0,
        "pct_under_10ms": round(100.0 * sum(1 for v in vals if v < SLA_MS) / len(vals), 1),
    }


def read_probe_csv(path, probe):
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path) as f:
        for r in csv.DictReader(f):
            try:
                rows.append({"t_epoch": float(r["t_epoch"]), "seq": int(r["seq"]), "rtt_ms": float(r["rtt_ms"]), "probe": probe})
            except (ValueError, KeyError):
                continue
    return rows


def window(rows, t0, a, b):
    return [r["rtt_ms"] for r in rows if t0 + a <= r["t_epoch"] <= t0 + b]


def start_servers(net, workload, rpc):
    """Start one TCP sink per (destination host, port range) needed by the workload."""
    need = {(w["dst"], w["base_port"], w["base_port"] + w["n"]) for w in workload}
    if rpc:
        need.add((RPC[1], 6000, 6001))
    procs = []
    for dst, lo, hi in sorted(need):
        procs.append(net.get(dst).popen(["python3", TRAFFIC_GEN, "server", "--base-port", str(lo), "--num-ports", str(hi - lo)]))
    time.sleep(1.0)
    for p in procs:
        if p.poll() is not None:
            raise RuntimeError("traffic sink failed to start")
    return procs


def run_scenario(net, client, sc, duration_s, results_dir):
    name = sc["name"]
    info(f"\n{'=' * 78}\n  SCENARIO [{sc['category'].upper()}] {name}: {sc['desc']}\n{'=' * 78}\n")
    sc_dir = os.path.join(results_dir, name)
    os.makedirs(sc_dir, exist_ok=True)
    os.makedirs(LIVE_DIR, exist_ok=True)

    client.configure_5tuple_forwarding(flow_timeout=25)
    devs = [d["id"] for d in client.get("/devices").get("devices", []) if d.get("available")]
    client.clear_scheduler_flows(devs, include_reactive=True)
    time.sleep(1.5)

    # warm ARP + host table for every pair used
    pairs = set(PINGS) | {(w["src"], w["dst"]) for w in sc["workload"]} | ({RPC} if sc["rpc"] else set())
    for s, d in pairs:
        net.get(s).cmd(f"ping -c 1 -W 1 {net.get(d).IP()} > /dev/null 2>&1")
    time.sleep(1.0)

    sinks = start_servers(net, sc["workload"], sc["rpc"])

    cfg = sc["scheduler"]
    ctrl = ElephantFlowScheduler(
        threshold_mb=cfg["threshold_mb"] if cfg["enabled"] else 1e9,
        adaptive=cfg["adaptive"] and cfg["enabled"],
        enable_meter=cfg["meter"],
        poll_interval=0.5,
        telemetry_csv=os.path.join(sc_dir, "telemetry.csv"),
        events_json=os.path.join(sc_dir, "events.json"),
        live_state=os.path.join(LIVE_DIR, "live_state.json"),
        quiet=False,
    )
    th = threading.Thread(target=ctrl.run, daemon=True)
    th.start()
    time.sleep(2.0)

    # Mice probes (ICMP) start now; the RPC mice too
    probe_start = time.time()
    ping_n = int(duration_s / PING_INTERVAL)
    probes = []
    for s, d in PINGS:
        out = os.path.join(sc_dir, f"rtt_{s}_{d}.csv")
        p = net.get(s).popen(["python3", RTT_PROBE, "--dst", net.get(d).IP(), "--out", out,
                              "--count", str(ping_n), "--interval", str(PING_INTERVAL)],
                             stdout=subprocess.PIPE, text=True)
        probes.append((s, d, out, p))
    rpc_proc = None
    rpc_json = os.path.join(sc_dir, "rpc.json")
    if sc["rpc"]:
        rpc_proc = net.get(RPC[0]).popen(["python3", TRAFFIC_GEN, "rpc", "--host", net.get(RPC[1]).IP(),
                                          "--port", "6000", "--count", str(int(duration_s / 0.25)),
                                          "--size-kb", "10", "--interval", "0.25", "--out-json", rpc_json])
    info("*** 4 s clean mice baseline...\n")
    time.sleep(4.0)

    # Bulk workload
    bulk_start = time.time()
    bulk = []
    for i, w in enumerate(sc["workload"]):
        out = os.path.join(sc_dir, f"flows_{i}_{w['label']}_{w['src']}_{w['dst']}.json")
        bulk.append((w, out, net.get(w["src"]).popen([
            "python3", TRAFFIC_GEN, "client", "--host", net.get(w["dst"]).IP(), "--base-port", str(w["base_port"]),
            "--num-flows", str(w["n"]), "--size-mb", str(w["size_mb"]), "--stagger", str(w["stagger"]),
            "--out-json", out])))
    info(f"*** launched {len(bulk)} bulk generators ({sum(w['n'] for w, _, _ in bulk)} flows)\n")

    fail_info = {}
    if sc["link_fail"]:
        lf = sc["link_fail"]

        def _fail():
            time.sleep(max(0.0, bulk_start + lf["at"] - time.time()))
            net.configLinkStatus(lf["a"], lf["b"], "down")
            fail_info["fail_epoch"] = time.time()
            info(f"*** LINK FAILURE injected: {lf['a']} <-> {lf['b']}\n")
            time.sleep(lf["restore_after"])
            net.configLinkStatus(lf["a"], lf["b"], "up")
            fail_info["restore_epoch"] = time.time()
            info(f"*** link restored: {lf['a']} <-> {lf['b']}\n")

        threading.Thread(target=_fail, daemon=True).start()

    # wait for bulk (bounded) then probes
    deadline = bulk_start + duration_s - 4.0 + 25.0
    for w, out, p in bulk:
        try:
            p.wait(timeout=max(1.0, deadline - time.time()))
        except subprocess.TimeoutExpired:
            p.kill()
    bulk_end = time.time()
    loss = []
    for s, d, out, p in probes:
        try:
            txt, _ = p.communicate(timeout=max(5.0, probe_start + duration_s + 10 - time.time()))
        except subprocess.TimeoutExpired:
            p.kill()
            txt = ""
        tx = rx = 0
        for line in (txt or "").splitlines():
            if line.startswith("SUMMARY"):
                _, tx, rx = line.split()
                tx, rx = int(tx), int(rx)
        loss.append(100.0 * (tx - rx) / tx if tx else 0.0)
    if rpc_proc is not None:
        try:
            rpc_proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            rpc_proc.kill()

    time.sleep(1.0)
    ctrl.running = False
    th.join(timeout=6.0)
    for p in sinks:
        p.terminate()

    # ------------------------------ metrics ------------------------------
    rows = []
    for s, d, out, _ in probes:
        rows += read_probe_csv(out, f"{s}->{d}")
        if os.path.exists(out):
            os.remove(out)          # merged into mice_latency.csv below
    rows.sort(key=lambda r: r["t_epoch"])
    with open(os.path.join(sc_dir, "mice_latency.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_epoch", "elapsed_s", "probe", "seq", "rtt_ms"])
        for r in rows:
            w.writerow([r["t_epoch"], round(r["t_epoch"] - probe_start, 2), r["probe"], r["seq"], r["rtt_ms"]])

    bt = bulk_end - bulk_start
    mice = {
        "baseline": stats(window(rows, probe_start, 0, 3.8)),
        "initial_0_8s": stats(window(rows, bulk_start, 0, 8)),
        "steady": stats(window(rows, bulk_start, 8, max(9.0, bt - 1.0))),
        "loaded": stats(window(rows, bulk_start, 0, max(1.0, bt))),
    }
    loaded = window(rows, bulk_start, 0, max(1.0, bt))
    n_probe = max(1, len(PINGS))
    mice["sla_violation_s"] = round(sum(1 for v in loaded if v >= SLA_MS) * PING_INTERVAL / n_probe, 1)

    # bulk
    groups = {"elephant": [], "swarm": [], "medium": []}
    for w, out, _ in bulk:
        if os.path.exists(out):
            with open(out) as f:
                data = json.load(f)
            for fl in data.get("flows", []):
                if fl:
                    groups[w["kind"]].append(fl)
            os.remove(out)          # summarised into metrics.json

    def agg(fl):
        if not fl:
            return {}
        g = [x["goodput_mbps"] for x in fl]
        t = [x["fct_s"] for x in fl]
        return {"flows": len(fl), "mean_goodput_mbps": round(statistics.mean(g), 2),
                "sum_goodput_mbps": round(sum(g), 2), "mean_fct_s": round(statistics.mean(t), 2),
                "p95_fct_s": round(percentile(t, 95), 2), "max_fct_s": round(max(t), 2),
                "errors": sum(1 for x in fl if x.get("error"))}

    bulk_stats = {k: agg(v) for k, v in groups.items() if v}

    rpc_stats = {}
    if sc["rpc"] and os.path.exists(rpc_json):
        with open(rpc_json) as f:
            rj = json.load(f)
        t0 = rj["start_epoch"]
        lat = [(t0 + s["t"], s["rpc_ms"]) for s in rj["samples"]]
        def rs(sel):
            v = [x for t, x in lat if sel(t)]
            return {"count": len(v), "mean_ms": round(statistics.mean(v), 2), "p95_ms": round(percentile(v, 95), 2),
                    "p99_ms": round(percentile(v, 99), 2), "max_ms": round(max(v), 2)} if v else {}
        rpc_stats = {"baseline": rs(lambda t: t < bulk_start),
                     "loaded": rs(lambda t: bulk_start + 8 <= t <= bulk_end), "errors": rj["errors"]}

    # control-plane metrics
    ev = ctrl.events
    medium_ports = set()
    for w in sc["workload"]:
        if w["kind"] in ("medium", "swarm"):
            medium_ports |= set(range(w["base_port"], w["base_port"] + w["n"]))
    eleph_ports = set()
    for w in sc["workload"]:
        if w["kind"] == "elephant":
            eleph_ports |= set(range(w["base_port"], w["base_port"] + w["n"]))
    delays = [e["timestamp"] - bulk_start for e in ev if e["dport"] in eleph_ports]
    reroutes = [c for c in ctrl.control_events if c["kind"] == "reroute"]
    control = {
        "demotions": len(ev),
        "elephant_demotions": sum(1 for e in ev if e["dport"] in eleph_ports),
        "false_positive_demotions": sum(1 for e in ev if e["dport"] in medium_ports and sc["category"] == "sweep"),
        "medium_or_swarm_demotions": sum(1 for e in ev if e["dport"] in medium_ports),
        "detect_delay_mean_s": round(statistics.mean(delays), 2) if delays else None,
        "detect_delay_max_s": round(max(delays), 2) if delays else None,
        "install_latency_mean_ms": round(statistics.mean(e["install_latency_ms"] for e in ev), 1) if ev else None,
        "distinct_bulk_paths": len({tuple(e["secondary_path"]) for e in ev}),
        "reroutes": len(reroutes),
        "fallbacks": sum(1 for c in ctrl.control_events if c["kind"] == "fallback"),
        "fallback_delay_s": round(next(c["epoch"] for c in ctrl.control_events if c["kind"] == "fallback") - fail_info["fail_epoch"], 2)
        if "fail_epoch" in fail_info and any(c["kind"] == "fallback" for c in ctrl.control_events) else None,
        "reroute_delay_s": round(reroutes[0]["epoch"] - fail_info["fail_epoch"], 2)
        if reroutes and "fail_epoch" in fail_info else None,
        "adaptive_mode_entered": any(c["kind"] == "mode" and "CONGESTION" in c["msg"] for c in ctrl.control_events),
        "peak_primary_link_util": max((r["primary_max_link_util"] for r in ctrl.telemetry_rows), default=0),
    }

    result = {
        "scenario": name, "category": sc["category"], "desc": sc["desc"], "scheduler": sc["scheduler"],
        "bulk_start_s": round(bulk_start - probe_start, 2), "bulk_duration_s": round(bt, 2),
        "loss_pct": round(statistics.mean(loss), 2) if loss else 0.0,
        "mice": mice, "rpc": rpc_stats, "bulk": bulk_stats, "control": control, "link_failure": fail_info,
    }
    with open(os.path.join(sc_dir, "metrics.json"), "w") as f:
        json.dump(result, f, indent=2)

    st = mice["steady"]
    info(f"\n*** [{name}] steady mice mean={st.get('mean_ms')} ms  p95={st.get('p95_ms')} ms  "
         f"SLA(<10ms)={st.get('pct_under_10ms')}%  demotions={len(ev)}  reroutes={len(reroutes)}\n")
    return result


def summary_text(all_results):
    lines = ["=" * 132,
             "  TASK 2 (v2) - ELEPHANT vs MICE SCHEDULING ON THE 13-SWITCH / 14-HOST FABRIC",
             "=" * 132,
             f"{'Scenario':<17}|{'Cat':<9}|{'Mice mean':>10}|{'P95':>8}|{'P99':>8}|{'Max':>8}|{'<10ms':>7}|"
             f"{'Viol.s':>7}|{'Eleph Mbps':>11}|{'Demot.':>7}|{'Detect s':>9}|{'Loss%':>6}",
             "-" * 132]
    for name, r in all_results.items():
        m = r["mice"]["steady"] or r["mice"]["loaded"]
        e = r["bulk"].get("elephant") or r["bulk"].get("swarm") or {}
        c = r["control"]
        lines.append(
            f"{name:<17}|{r['category']:<9}|{m.get('mean_ms', 0):>10.2f}|{m.get('p95_ms', 0):>8.2f}|"
            f"{m.get('p99_ms', 0):>8.2f}|{m.get('max_ms', 0):>8.2f}|{m.get('pct_under_10ms', 0):>6.1f}%|"
            f"{r['mice']['sla_violation_s']:>7}|{e.get('mean_goodput_mbps', 0):>11}|{c['demotions']:>7}|"
            f"{str(c['detect_delay_mean_s']):>9}|{r['loss_pct']:>6}")
    lines.append("=" * 132)
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Task 2 extended experiment suite (needs sudo)")
    ap.add_argument("--only", default="", help="comma-separated scenario names")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--quick", action="store_true", help="shorter transfers/probes (smoke test)")
    ap.add_argument("--elephant-mb", type=float, default=30.0)
    ap.add_argument("--swarm-per-pair", type=int, default=15)
    ap.add_argument("--swarm-mb", type=float, default=1.5)
    ap.add_argument("--duration", type=int, default=34, help="mice probe duration per scenario (s)")
    args = ap.parse_args()
    if not args.list and not claim_mininet("run_experiments.py"):
        raise SystemExit(1)

    if args.quick:
        args.elephant_mb, args.duration = 15.0, 24
    scenarios = build_scenarios(args.elephant_mb, args.swarm_per_pair, args.swarm_mb)
    if args.list:
        for n, s in scenarios.items():
            print(f"{n:<17} [{s['category']}] {s['desc']}")
        return
    chosen = [n for n in args.only.split(",") if n] or list(scenarios)
    unknown = [n for n in chosen if n not in scenarios]
    if unknown:
        sys.exit(f"unknown scenarios: {unknown}")

    setLogLevel("info")
    os.makedirs(RESULTS_DIR, exist_ok=True)
    client = OnosClient()
    meta = topology_meta()
    net = build_network()
    net.start()
    all_results = {}
    try:
        if not wait_for_onos_ready(client, expected_switches=len(meta["switch_ids"]),
                                   expected_links=meta["expected_links_directed"], timeout_s=60):
            info("[ERROR] ONOS did not discover the full fabric. Is ONOS running (REST :8181, OF :6653)?\n")
            sys.exit(1)
        client.configure_5tuple_forwarding(flow_timeout=25)
        time.sleep(1.0)
        info("*** pingall to populate ONOS host table...\n")
        net.pingAll()
        time.sleep(2.0)

        for n in chosen:
            all_results[n] = run_scenario(net, client, scenarios[n], args.duration, RESULTS_DIR)
            time.sleep(3.0)

        path = os.path.join(RESULTS_DIR, "all_metrics.json")
        merged = {}
        if os.path.exists(path):
            with open(path) as f:
                merged = json.load(f)
        merged.update(all_results)
        with open(path, "w") as f:
            json.dump(merged, f, indent=2)
        txt = summary_text(merged)
        with open(os.path.join(RESULTS_DIR, "summary.txt"), "w") as f:
            f.write(txt + "\n")
        print("\n" + txt)
    finally:
        try:
            devs = [d["id"] for d in client.get("/devices").get("devices", [])]
            client.clear_scheduler_flows(devs)
        except Exception:
            pass
        net.stop()
        release_mininet()

    chart = os.path.join(SCRIPT_DIR, "generate_charts.py")
    if os.path.exists(chart):
        subprocess.run([sys.executable, chart, "--results-dir", RESULTS_DIR], check=False)


if __name__ == "__main__":
    main()
