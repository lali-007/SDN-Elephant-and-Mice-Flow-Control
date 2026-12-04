#!/usr/bin/env python3
"""
`pdu` command for the Mininet CLI - a "Simple PDU" like Cisco Packet Tracer, but YOU choose the size.

    mininet> pdu h1 h5 icmp 1400            # 4 ICMP echoes, 1400-byte payload   (add: count=20)
    mininet> pdu h2 h6 tcp 50MB             # one 50 MB TCP transfer, reports FCT + goodput + whether it was demoted
    mininet> pdu h2 h6 tcp 800KB flows=5    # 5 parallel 800 KB flows (e.g. sub-threshold swarm)
    mininet> pdu h2 h6 tcp 50MB ping=h3:h9  # while it runs, ping h3->h9 and report mice RTT (SLA 10 ms)
    mininet> pdu h2 h6 tcp duration=30      # stream for 30 s (size ignored; type any size, e.g. 0)
    mininet> pdu h1 h5 icmp 1400 duration=20 # ping for 20 s
    mininet> pduhelp

Sizes: plain number = MB for tcp / bytes for icmp; suffix B, KB, MB, GB accepted.
Controller verdict (demoted / not demoted) is read from live/live_state.json written by flow_scheduler.py.
"""
import json
import os
import threading
import re
import shlex
import statistics
import subprocess
import time

from mininet.cli import CLI

HERE = os.path.dirname(os.path.abspath(__file__))
TRAFFIC_GEN = os.path.join(HERE, "traffic_gen.py")
LIVE_STATE = os.path.join(HERE, "live", "live_state.json")
_port = [7000]
UNITS = {"B": 1, "KB": 1000, "MB": 1_000_000, "GB": 1_000_000_000}


def parse_size(txt, default_unit):
    m = re.fullmatch(r"([\d.]+)\s*([a-zA-Z]*)", txt.strip())
    if not m:
        raise ValueError(f"bad size '{txt}' (examples: 1400, 800KB, 50MB)")
    unit = (m.group(2) or default_unit).upper().rstrip("S")
    unit = unit if unit.endswith("B") else unit + "B"
    if unit not in UNITS:
        raise ValueError(f"unknown unit '{m.group(2)}'")
    return int(float(m.group(1)) * UNITS[unit])


def controller_state():
    try:
        with open(LIVE_STATE) as f:
            return json.load(f)
    except Exception:
        return None


def ping_stats(out):
    rtts = [float(x) for x in re.findall(r"time=([\d.]+) ms", out)]
    m = re.search(r"(\d+) packets transmitted, (\d+) (?:packets )?received", out)
    tx, rx = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
    return tx, rx, rtts


QUEUE_DIR = os.path.join(HERE, "live", "pdu_queue")
RESULT_DIR = os.path.join(HERE, "live", "pdu_results")


def _run(host, cmd, timeout):
    """Run a shell command on a Mininet host without touching the host's CLI shell (thread-safe)."""
    p = host.popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        return p.communicate(timeout=timeout)[0] or ""
    except subprocess.TimeoutExpired:
        p.kill()
        return ""


def execute(net, spec, progress=None, ctx=None):
    """Run one PDU. spec: src,dst,proto,size,count,duration,flows,ping. Returns {'ok','lines','summary'}.
    progress(dict) is called ~4x/s with live byte counts / throughput / RTTs while the transfer runs."""
    progress = progress or (lambda d: None)
    ctx = ctx if ctx is not None else {"procs": [], "aborted": False}
    src, dst, proto = spec["src"], spec["dst"], str(spec.get("proto", "tcp")).lower()
    size = str(spec.get("size") or "0")
    dur = float(spec.get("duration") or 0)
    hs, hd = net.get(src), net.get(dst)
    L = [f"PDU {proto.upper()} {src}({hs.IP()}) -> {dst}({hd.IP()})"]
    summ = {}
    live = {"proto": proto, "src": src, "dst": dst, "src_ip": hs.IP(), "dst_ip": hd.IP(), "duration": dur,
            "t": 0.0, "sent_bytes": 0, "mbps": 0.0, "samples": [], "rtts": [], "base_port": None, "flows": 1,
            "target_bytes": 0}
    if proto == "icmp":
        nbytes = parse_size(size, "B")
        if not 0 <= nbytes <= 65507:
            raise ValueError("ICMP payload must be 0-65507 bytes")
        n_or_w = f"-w {int(dur)}" if dur > 0 else f"-c {int(spec.get('count') or 4)}"
        live.update(target_bytes=nbytes, count=int(spec.get("count") or 4))
        p = hs.popen(f"exec ping {n_or_w} -s {nbytes} -i 0.2 -W 2 {hd.IP()}", shell=True,
                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        ctx["procs"].append(p)
        out, t0 = [], time.time()
        for line in p.stdout:
            out.append(line)
            if "bytes from" in line:            # a reply (payloads < 8 B carry no timestamp, so no time=)
                m = re.search(r"time=([\d.]+) ms", line)
                live["replies"] = live.get("replies", 0) + 1
                if m:
                    live["rtts"].append(float(m.group(1)))
                live["t"] = round(time.time() - t0, 2)
                progress(live)
        p.wait()
        tx, rx, rtts = ping_stats("".join(out))
        if ctx["aborted"]:
            L.append(f"  ABORTED by user after {live['t']} s ({len(rtts)} replies)")
            return {"ok": False, "aborted": True, "lines": L, "summary": {}}
        rtt_txt = (f"RTT min/mean/max = {min(rtts):.2f}/{statistics.mean(rtts):.2f}/{max(rtts):.2f} ms" if rtts
                   else "RTT n/a (payload < 8 B has no timestamp)")
        if rx:
            L.append(f"  payload {nbytes} B  sent {tx}  received {rx}  loss {100 * (tx - rx) / max(tx, 1):.0f}%  {rtt_txt}")
            L.append("  RESULT: SUCCESS" if rx == tx else "  RESULT: PARTIAL LOSS")
            summ = {"sent": tx, "received": rx, "loss_pct": round(100 * (tx - rx) / max(tx, 1), 1)}
            if rtts:
                summ.update(min_rtt_ms=min(rtts), mean_rtt_ms=round(statistics.mean(rtts), 2), max_rtt_ms=max(rtts))
        else:
            L.append(f"  RESULT: FAILED (no reply, sent {tx})")
        return {"ok": rx > 0, "lines": L, "summary": summ}
    if proto != "tcp":
        raise ValueError("protocol must be icmp or tcp")
    nbytes = parse_size(size, "MB") if dur <= 0 else 0
    if dur <= 0 and nbytes <= 0:
        raise ValueError("give a size or a duration")
    flows = int(spec.get("flows") or 1)
    base = _port[0]
    _port[0] += flows + 1
    live.update(base_port=base, flows=flows, target_bytes=nbytes * flows)
    sink = hd.popen(["python3", TRAFFIC_GEN, "server", "--base-port", str(base), "--num-ports", str(flows)])
    ctx["procs"].append(sink)
    time.sleep(0.7)
    pingp = None
    ping = spec.get("ping") or ""
    if ping:
        ps, pd = ping.split(":")
        pingp = net.get(ps).popen(f"exec ping -w {int(dur) + 3 if dur > 0 else 60} -i 0.2 {net.get(pd).IP()}",
                                  shell=True, stdout=subprocess.PIPE, text=True)
        ctx["procs"].append(pingp)
        time.sleep(1.5)
    tag = f"{os.getpid()}_{int(time.time())}_{base}"   # unique per run: never read another run's leftover file
    outj, prog = f"/tmp/pdu_{tag}.json", f"/tmp/pdu_{tag}.prog"
    t0 = time.time()
    cp = hs.popen(f"exec python3 {shlex.quote(TRAFFIC_GEN)} client --host {hd.IP()} --base-port {base} --num-flows {flows} "
                  f"--size-mb {nbytes / 1e6} --duration {dur} --progress-file {prog} --out-json {outj}", shell=True,
                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    ctx["procs"].append(cp)
    last_sent, last_t = 0, 0.0
    while cp.poll() is None:
        time.sleep(0.25)
        try:
            with open(prog) as f:
                pr = json.load(f)
        except Exception:
            continue
        sent = sum(pr["sent"])
        dt = pr["t"] - last_t
        if dt > 0:
            live["mbps"] = round((sent - last_sent) * 8 / dt / 1e6, 2)
            live["samples"].append([pr["t"], live["mbps"]])
            last_sent, last_t = sent, pr["t"]
        live.update(t=pr["t"], sent_bytes=sent)
        progress(live)
    res = cp.communicate()[0] or ""
    t1 = time.time()
    sink.terminate()
    if pingp is not None and ctx["aborted"]:
        pingp.terminate()
    if ctx["aborted"]:
        L.append(f"  ABORTED by user after {live['t']:.1f} s, {live['sent_bytes'] / 1e6:.2f} MB sent")
        return {"ok": False, "aborted": True, "lines": L,
                "summary": {"sent_mb": round(live["sent_bytes"] / 1e6, 2), "wall_s": live["t"]}}
    try:
        with open(outj) as f:
            data = json.load(f)["flows"]
    except Exception:
        L.append("  RESULT: FAILED\n" + res)
        return {"ok": False, "lines": L, "summary": {}}
    ok = [f for f in data if f and not f.get("error")]
    what = f"{dur:g} s stream" if dur > 0 else f"{nbytes / 1e6:.3f} MB each"
    L.append(f"  {len(ok)}/{flows} flows OK, {what} (dst ports {base}-{base + flows - 1})")
    for f in ok[:5]:
        L.append(f"   port {f['dst_port']}: sent {f['sent_mb']} MB, FCT {f['fct_s']} s, goodput {f['goodput_mbps']} Mbps")
    if ok:
        tot = sum(f["sent_bytes"] for f in ok) / 1e6
        L.append(f"  total: {tot:.2f} MB in {t1 - t0:.2f} s")
        summ = {"flows_ok": len(ok), "total_mb": round(tot, 2), "wall_s": round(t1 - t0, 2),
                "goodput_mbps": round(tot * 8 / max(t1 - t0, 1e-3), 2),
                "fct_s": round(max(f["fct_s"] for f in ok), 2)}
        live.update(sent_bytes=int(tot * 1e6))
    if pingp is not None:
        pingp.terminate()
        tx, rx, rtts = ping_stats(pingp.communicate()[0] or "")
        if rtts:
            p95 = sorted(rtts)[int(0.95 * (len(rtts) - 1))]
            met = p95 < 10
            L.append(f"  mice {ping}: mean {statistics.mean(rtts):.2f} ms, P95 {p95:.2f} ms, max {max(rtts):.2f} ms "
                     f"-> SLA(<10ms) {'MET' if met else 'VIOLATED'}")
            summ.update({"mice_p95_ms": round(p95, 2), "mice_mean_ms": round(statistics.mean(rtts), 2), "sla_met": met})
    st = controller_state()
    if st and "state" in st:
        thr = st["state"].get("threshold_mb")
        dem = [e for e in st["state"].get("events", []) if e.get("kind") == "demote"
               and any(f"{hd.IP()}:{p}" in e.get("msg", "") for p in range(base, base + flows))]
        n = sum(1 for f in ok if (f["sent_bytes"] / 1e6) > (thr or 1e9))
        L.append(f"  controller threshold {thr} MB: each flow is "
                 f"{'an ELEPHANT (should be demoted)' if n else 'a MOUSE/medium (stays on express path)'}"
                 + (f"; {len(dem)} demotion event(s) logged" if dem else ""))
        summ["demotions"] = len(dem)
        summ["threshold_mb"] = thr
    progress(live)
    return {"ok": bool(ok), "lines": L, "summary": summ}


PROGRESS_DIR = os.path.join(HERE, "live", "pdu_progress")


def _write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f)
    os.replace(tmp, path)


RUNNING = {}   # transfer id -> ctx (processes to kill on abort)


def _kill(ctx):
    ctx["aborted"] = True
    for p in ctx["procs"]:
        try:
            p.kill()
        except Exception:
            pass


def _handle(net, fn, spec):
    pid = spec.get("id", fn)
    ctx = RUNNING[pid] = {"procs": [], "aborted": False}
    meta = {"id": pid, "spec": spec, "status": "running", "started": time.time()}
    ppath = os.path.join(PROGRESS_DIR, f"{pid}.json")

    def cb(live):
        _write_json(ppath, dict(meta, live=live))

    res = {"id": pid, "spec": spec, "status": "done", "submitted": spec.get("submitted")}
    try:
        res.update(execute(net, spec, cb, ctx))
    except Exception as exc:
        res.update(ok=False, lines=[f"error: {exc}"], summary={})
    res["finished"] = time.time()
    RUNNING.pop(pid, None)
    if res.get("aborted"):
        res["status"] = "aborted"
    _write_json(os.path.join(RESULT_DIR, fn), res)
    try:
        prev = json.load(open(ppath))
    except Exception:
        prev = {}
    _write_json(ppath, dict(prev, id=pid, spec=spec, status=res["status"], result=res))


def start_queue_worker(net):
    """Background thread: runs PDU requests that the web dashboard drops into live/pdu_queue/ (one thread each)."""
    for d in (QUEUE_DIR, RESULT_DIR, PROGRESS_DIR):
        os.makedirs(d, exist_ok=True)
        # This runs as root (sudo), but dashboard.py runs as the normal user and must be able to drop requests
        # into these folders: give them to the user who ran sudo.
        try:
            os.chown(d, int(os.environ["SUDO_UID"]), int(os.environ["SUDO_GID"]))
        except (KeyError, ValueError, OSError):
            pass

    def loop():
        while True:
            try:
                _write_json(os.path.join(HERE, "live", "pdu_worker.json"),
                            {"epoch": time.time(), "hosts": sorted(h.name for h in net.hosts)})
            except Exception:
                pass
            for fn in sorted(os.listdir(QUEUE_DIR)):
                path = os.path.join(QUEUE_DIR, fn)
                try:
                    with open(path) as f:
                        spec = json.load(f)
                    os.remove(path)
                except Exception:
                    continue
                if spec.get("abort"):
                    target = spec["abort"]
                    for k, c in list(RUNNING.items()):
                        if target in ("all", k):
                            _kill(c)
                    if target == "all":   # also sweep orphans (e.g. started before this session)
                        subprocess.run(["pkill", "-f", "traffic_gen.py (client|server)"], check=False)
                    continue
                _write_json(os.path.join(PROGRESS_DIR, f"{spec.get('id', fn)}.json"),
                            {"id": spec.get("id", fn), "spec": spec, "status": "starting"})
                threading.Thread(target=_handle, args=(net, fn, spec), daemon=True).start()
            time.sleep(0.4)

    threading.Thread(target=loop, daemon=True).start()


class PduCLI(CLI):
    def __init__(self, *a, **kw):
        try:
            start_queue_worker(a[0])
        except Exception:
            pass
        super().__init__(*a, **kw)

    def do_pduhelp(self, _line):
        """Show pdu usage."""
        print(__doc__)

    def do_pdu(self, line):
        """pdu <src> <dst> <icmp|tcp> [size] [count=N] [duration=S] [flows=N] [ping=a:b]"""
        try:
            a = line.split()
            if len(a) < 3:
                raise ValueError("need src dst proto [size]")
            rest = a[3:]
            spec = dict(src=a[0], dst=a[1], proto=a[2],
                        size=rest[0] if rest and "=" not in rest[0] else "0")
            spec.update(dict(x.split("=", 1) for x in rest if "=" in x))
            print("\n".join(execute(self.mn, spec)["lines"]))
        except Exception as exc:
            print(f"pdu error: {exc}\nusage: pdu <src> <dst> <icmp|tcp> [size] [count=N] [duration=S] [flows=N] [ping=a:b]   (pduhelp)")
