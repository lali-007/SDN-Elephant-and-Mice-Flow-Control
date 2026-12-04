#!/usr/bin/env python3
"""Offline self-test of the scheduler logic against a mock ONOS (no Mininet / ONOS / sudo needed).
Checks: elephant detection, least-loaded multi-path spreading, adaptive top-K shedding, link-failure reroute,
idle release, live-state export, and fallback when no bulk path is left.   Run:  python3 selftest_scheduler.py"""
import json, os, tempfile, time
import flow_scheduler as fs
from topo_meta import topology_meta, onos_id, switch_num

META = topology_meta("fabric")


class MockResp:
    def __init__(self, code=200): self.status_code = code; self.headers = {}; self.text = ""


class MockOnos:
    """Minimal ONOS REST stand-in. Port number on switch X toward Y = 100 + number of Y."""
    def __init__(self, meta=META):
        self.meta = meta
        self.down = set()
        self.installed = []   # (dev, criteria-key, out_port)
        self.flows = {}       # dev -> list of ONOS flow dicts
        self.port_bytes = {}

    def link_up(self, a, b): return frozenset((a, b)) not in self.down

    def get(self, path):
        if path == "/devices":
            return {"devices": [{"id": onos_id(i), "available": True} for i in self.meta["switch_ids"]]}
        if path == "/links":
            out = []
            for lk in self.meta["links"]:
                if lk["kind"] == "access": continue
                a, b = lk["a"], lk["b"]
                if not self.link_up(a, b): continue
                for x, y in ((a, b), (b, a)):
                    out.append({"state": "ACTIVE", "src": {"device": onos_id(switch_num(x)), "port": str(100 + switch_num(y))},
                                "dst": {"device": onos_id(switch_num(y)), "port": str(100 + switch_num(x))}})
            return {"links": out}
        if path == "/hosts":
            return {"hosts": [{"mac": "00:00:00:00:00:%02x" % int(h["name"][1:]), "ipAddresses": [h["ip"]],
                               "locations": [{"elementId": onos_id(switch_num(h["leaf"])), "port": str(int(h["name"][1:]))}]}
                              for h in self.meta["hosts"]]}
        if path == "/statistics/ports":
            return {"statistics": []}
        if path.startswith("/flows/"):
            dev = path.split("/flows/")[1].replace("%3A", ":")
            return {"flows": self.flows.get(dev, [])}
        return {}

    def post(self, path, payload):
        if path.startswith("/flows/"):
            self.installed.append((payload["deviceId"], payload["selector"]["criteria"], payload["treatment"]["instructions"][-1]["port"]))
        return MockResp(201)

    def delete(self, path): return MockResp(204)

    def configure_5tuple_forwarding(self, flow_timeout=25): return True
    def clear_scheduler_flows(self, devices, include_reactive=False): return 0


def tcp_flow(src_ip, dst_ip, sport, dport, nbytes, out_port, prio=10):
    return {"priority": prio, "bytes": nbytes, "packets": nbytes // 1400, "life": 5, "appId": "org.onosproject.fwd",
            "selector": {"criteria": [{"type": "IPV4_SRC", "ip": src_ip + "/32"}, {"type": "IPV4_DST", "ip": dst_ip + "/32"},
                                      {"type": "IP_PROTO", "protocol": 6}, {"type": "TCP_SRC", "tcpPort": sport},
                                      {"type": "TCP_DST", "tcpPort": dport}]},
            "treatment": {"instructions": [{"type": "OUTPUT", "port": str(out_port)}]}}


def make(kind="fabric", **kw):
    s = fs.ElephantFlowScheduler(topo_kind=kind, quiet=True, **kw)
    s.client = MockOnos(topology_meta(kind)); s.topo.client = s.client
    s.topo.refresh(); s.start_ts = time.monotonic(); s.start_wall = time.time()
    return s


def express_port(leaf): return 100 + 1   # toward s1 (express spine E1)


ok = True
def check(name, cond):
    global ok; ok &= bool(cond); print(("PASS  " if cond else "FAIL  ") + name)


# 1. Elephant above threshold is demoted, mouse is not; downstream-first install
s = make(threshold_mb=2.0)
s.client.flows[onos_id(3)] = [tcp_flow("10.0.0.2", "10.0.0.6", 40000, 5000, 3_000_000, express_port(3)),
                              tcp_flow("10.0.0.1", "10.0.0.5", 40001, 80, 20_000, express_port(3))]
s.poll_once()
check("elephant (3 MB > 2 MB) demoted, mouse untouched", len(s.events) == 1 and s.events[0]["dport"] == 5000)
path = s.events[0]["secondary_path"]
check("bulk path avoids both express spines", not ({onos_id(1), onos_id(2)} & set(path)))
check("make-before-break order: ingress leaf programmed last", s.client.installed[-1][0] == onos_id(3))

# 2. Least-loaded spreading across diverse bulk paths (pod1 -> pod2, many elephants)
s = make(threshold_mb=2.0)
for i in range(6):
    s.client.flows.setdefault(onos_id(3), []).append(tcp_flow("10.0.0.2", "10.0.0.6", 41000 + i, 5000 + i, 3_000_000, express_port(3)))
s.poll_once()
paths = {tuple(e["secondary_path"]) for e in s.events}
check("6 elephants use >1 distinct bulk path (least-loaded)", len(paths) > 1)

# 3. Adaptive top-K: swarm below threshold is untouched in fixed mode, shed in adaptive mode
def swarm(sched):
    for i in range(20):
        sched.client.flows.setdefault(onos_id(3), []).append(tcp_flow("10.0.0.2", "10.0.0.6", 42000 + i, 5000 + i, 700_000 + i * 1000, express_port(3)))
s = make(threshold_mb=2.0); swarm(s); s.poll_once()
check("fixed threshold: 20 sub-threshold flows -> 0 demotions (boundary case)", len(s.events) == 0)
s = make(threshold_mb=2.0, adaptive=True, adaptive_threshold_mb=0.3, topk=4); swarm(s)
s.primary_max_util = 0.9            # pretend congestion measured
s.sample_spine_utilization_mbps = lambda: (30.0, 0.0, 0)
s.poll_once()
check("adaptive: congestion -> top-4 sub-threshold flows demoted", len(s.events) == 4 and s.congested)
check("adaptive: reason recorded", all(e["reason"] == "adaptive-congestion" for e in s.events))

# 4. Link failure -> reroute
s = make(threshold_mb=2.0)
s.client.flows[onos_id(3)] = [tcp_flow("10.0.0.2", "10.0.0.6", 43000, 5000, 3_000_000, express_port(3))]
s.poll_once()
first = s.events[0]["secondary_path"]
a, b = first[1], first[2]            # inner link of chosen path
s.client.down.add(frozenset(("s%d" % int(a[-16:], 16), "s%d" % int(b[-16:], 16))))
s.refresh_links_and_check(1.0)
newp = list(s.demoted_rt.values())[0]["path"]
check("reroute after link failure avoids dead link", newp != first and any(c["kind"] == "reroute" for c in s.control_events))

# 5. Idle release
rt = list(s.demoted_rt.values())[0]; rt["installed"] -= 30; rt["last_change"] -= 30
s.client.flows[onos_id(3)][0]["bytes"] = 4_300_000   # lagging ONOS stats catch up after demotion
s.poll_once()
check("idle demoted flow released", len(s.demoted_flows) == 0 and any(c["kind"] == "release" for c in s.control_events))

# 5b. Regression: a finished flow with a stale reactive counter must NOT be demoted again after release
s.poll_once(); s.poll_once()
check("stale counter of finished flow not re-demoted (no flapping)", len(s.events) == 1)

# 6. Live state
tmp = tempfile.mkdtemp(); p = os.path.join(tmp, "live.json")
s.live_state = p; s.poll_once()
st = json.load(open(p))
check("live state JSON has links/flows/events", st["links"] and "events" in st and st["topo"] == "fabric")
# 7. No bulk path left -> fallback to express forwarding; restored -> demoted again
c = make(threshold_mb=2.0)
check("fabric has 13 switches and 14 hosts", len(c.topo.devices) == 13 and len(c.topo.host_by_ip) == 14)
c.client.flows[onos_id(3)] = [tcp_flow("10.0.0.2", "10.0.0.6", 44000, 5000, 3_000_000, express_port(3))]
c.poll_once()
check("elephant L1 -> L3 demoted", len(c.demoted_flows) == 1)
c.client.down.add(frozenset(("s3", "s9"))); c.refresh_links_and_check(1.0)   # L1's only bulk uplink fails
check("L1 bulk uplink down, no bulk path left -> fallback to express forwarding",
      any(e["kind"] == "fallback" for e in c.control_events) and len(c.demoted_flows) == 0)
c.client.down.clear(); c.refresh_links_and_check(2.0); c.poll_once()
check("uplink restored -> elephant demoted again automatically", len(c.demoted_flows) == 1)

print("\nALL PASS" if ok else "\nSOME FAILED"); raise SystemExit(0 if ok else 1)
