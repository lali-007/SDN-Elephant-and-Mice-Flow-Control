#!/usr/bin/env python3
"""
Single source of truth for the Task 2 data-center topology (pure Python, no Mininet import).

Used by:
  - dc_fabric.py        -> builds the Mininet network from this description
  - flow_scheduler.py   -> link capacities, primary-spine ids, expected host count
  - dashboard.py        -> node layout / link kinds for the live topology view

Topology "fabric": 3-pod, dual-express-spine Clos with a bulk plane and a border leaf
  13 switches, 14 hosts, 41 links (14 host links + 27 switch links).

Link kinds:
  access   : host <-> ToR leaf (100 Mbps)
  express  : leaf <-> express spine, low-latency "mice" plane (2 hops between racks)
  bulk     : leaf <-> pod-bulk switch, pod-bulk mesh, bulk core (scavenger "elephant" plane, 3-4 hops)
"""


def dpid_hex(n):
    """Mininet dpid string (16 hex digits)."""
    return "%016x" % n


def onos_id(n):
    """ONOS device id for switch sN."""
    return "of:%016x" % n


def _mk(name, role, label, x, y):
    return {"name": name, "role": role, "label": label, "x": x, "y": y}


# ---------------------------------------------------------------------------
# Large "fabric" topology
# ---------------------------------------------------------------------------
def _fabric():
    nodes = []
    # Express spines (primary plane) -- s1, s2
    nodes.append(_mk("s1", "express", "E1", 330, 40))
    nodes.append(_mk("s2", "express", "E2", 720, 40))
    # Leaves (ToR) s3..s8 in 3 pods, border leaf s12
    leaf_x = {"s3": 120, "s4": 250, "s5": 400, "s6": 530, "s7": 680, "s8": 810, "s12": 940}
    labels = {"s3": "L1", "s4": "L2", "s5": "L3", "s6": "L4", "s7": "L5", "s8": "L6", "s12": "BL"}
    for sw, x in leaf_x.items():
        nodes.append(_mk(sw, "leaf", labels[sw], x, 250))
    # Pod bulk switches s9..s11 and bulk core s13
    nodes.append(_mk("s9", "bulk", "PB1", 185, 130))
    nodes.append(_mk("s10", "bulk", "PB2", 465, 130))
    nodes.append(_mk("s11", "bulk", "PB3", 745, 130))
    nodes.append(_mk("s13", "bulk", "BC", 940, 130))

    # Hosts: 2 per leaf (h1..h12) + external storage host h13 on border leaf
    hosts = []
    leaf_of_host = {}
    host_leafs = ["s3", "s4", "s5", "s6", "s7", "s8"]
    for i, leaf in enumerate(host_leafs):
        for k in range(2):
            hn = 2 * i + k + 1
            hosts.append({"name": f"h{hn}", "ip": f"10.0.0.{hn}", "leaf": leaf})
            leaf_of_host[f"h{hn}"] = leaf
            nodes.append(_mk(f"h{hn}", "host", f"h{hn}", leaf_x[leaf] + (-24 if k == 0 else 24), 360))
    # Two storage / WAN-gateway servers behind the border leaf (h13, h14)
    for k, hn in enumerate((13, 14)):
        hosts.append({"name": f"h{hn}", "ip": f"10.0.0.{hn}", "leaf": "s12"})
        nodes.append(_mk(f"h{hn}", "host", f"h{hn}", leaf_x["s12"] + (-24 if k == 0 else 24), 360))

    links = []
    for h in hosts:
        links.append({"a": h["name"], "b": h["leaf"], "bw": 100, "delay": "0.1ms", "queue": 1000, "kind": "access"})
    # Express: every leaf (incl. border) to both express spines, 20 Mbps, 1 ms, 100-pkt queue
    for leaf in list(host_leafs) + ["s12"]:
        for spine in ("s1", "s2"):
            links.append({"a": leaf, "b": spine, "bw": 20, "delay": "1ms", "queue": 100, "kind": "express"})
    # Bulk: leaf -> its pod-bulk switch (20 Mbps, 2 ms, 200-pkt queue)
    pod_bulk = {"s3": "s9", "s4": "s9", "s5": "s10", "s6": "s10", "s7": "s11", "s8": "s11"}
    for leaf, pb in pod_bulk.items():
        links.append({"a": leaf, "b": pb, "bw": 20, "delay": "2ms", "queue": 200, "kind": "bulk"})
    # Pod-bulk full mesh (30 Mbps) -> two diverse bulk paths between any pair of pods
    for a, b in (("s9", "s10"), ("s10", "s11"), ("s9", "s11")):
        links.append({"a": a, "b": b, "bw": 30, "delay": "2ms", "queue": 200, "kind": "bulk"})
    # Bulk core (40 Mbps) connects the three pods and the border leaf
    for pb in ("s9", "s10", "s11"):
        links.append({"a": pb, "b": "s13", "bw": 40, "delay": "2ms", "queue": 200, "kind": "bulk"})
    links.append({"a": "s12", "b": "s13", "bw": 20, "delay": "2ms", "queue": 200, "kind": "bulk"})

    return {
        "kind": "fabric",
        "title": "3-Pod Dual-Express-Spine Clos with Bulk Plane + Border Leaf",
        "nodes": nodes,
        "links": links,
        "hosts": hosts,
        "primary_spines": ["s1", "s2"],
        "switch_ids": list(range(1, 14)),
        "expected_hosts": 14,
        "expected_links_directed": 2 * (len(links) - len(hosts)),
    }


_CACHE = {}
DEFAULT_TOPO = "fabric"


def topology_meta(kind=DEFAULT_TOPO):
    if kind != "fabric":
        raise ValueError(f"unknown topology kind: {kind}")
    if kind not in _CACHE:
        _CACHE[kind] = _fabric()
    return _CACHE[kind]


def switch_num(name):
    """'s12' -> 12"""
    return int(name[1:])


def link_capacity_map(kind=DEFAULT_TOPO):
    """{(onos_id_a, onos_id_b): bw_mbps} for switch-to-switch links, both directions."""
    meta = topology_meta(kind)
    caps = {}
    for lk in meta["links"]:
        if lk["kind"] == "access":
            continue
        a, b = onos_id(switch_num(lk["a"])), onos_id(switch_num(lk["b"]))
        caps[(a, b)] = lk["bw"]
        caps[(b, a)] = lk["bw"]
    return caps


def primary_spine_ids(kind=DEFAULT_TOPO):
    return {onos_id(switch_num(s)) for s in topology_meta(kind)["primary_spines"]}


if __name__ == "__main__":
    for k in ("fabric",):
        m = topology_meta(k)
        sw = [n for n in m["nodes"] if n["role"] != "host"]
        print(f"{k}: {len(sw)} switches, {len(m['hosts'])} hosts, "
              f"{len(m['links'])} links ({m['expected_links_directed']} directed switch links)")
