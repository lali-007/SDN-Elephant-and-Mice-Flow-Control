#!/usr/bin/env python3
r"""
3-Pod Dual-Express-Spine Clos Fabric with Bulk Plane and Border Leaf (Mininet / OVS OpenFlow 1.3)
================================================================================================
Built from topo_meta.py (single source of truth shared with the controller and dashboard).

Design rationale (modelled on production leaf-spine DCNs):
  * Leaf-spine Clos with multiple spines and ECMP-style path diversity
      - Al-Fares et al., "A Scalable, Commodity Data Center Network Architecture", SIGCOMM 2008
      - Greenberg et al., "VL2: A Scalable and Flexible Data Center Network", SIGCOMM 2009
      - Andreyev, "Introducing data center fabric, the next-generation Facebook data center network", 2014
      - Cisco ACI / Arista leaf-spine design guides (2 spines minimum, every leaf dual-homed)
  * Pods of 2 ToR leaves (2 servers each) + a border leaf toward storage / WAN, as in fabric-style deployments.
  * Two planes:
      EXPRESS plane (s1,s2)          : every leaf dual-homed to both express spines (20 Mbps, 1 ms).
                                       Inter-rack path = 2 hops, ~4 ms RTT -> default path for new flows.
      BULK plane   (s9,s10,s11,s13)  : pod bulk switches PB1..PB3, fully meshed (30 Mbps), plus a bulk core BC
                                       (40 Mbps) that also reaches the border leaf. Inter-pod path = 3 hops
                                       (direct PB-PB) or 4 hops (via BC / third pod) -> several diverse
                                       candidate paths for demoted elephants (least-loaded selection).
  * Hop asymmetry (2-hop express vs 3/4-hop bulk) makes ONOS shortest-path forwarding place every new flow on the
    express plane, with no static overrides, so per-5-tuple counters exist for elephant detection.

        E1(s1)              E2(s2)          express spines; every leaf links to both (20 Mbps, 1 ms)
   PB1(s9)   PB2(s10)   PB3(s11)   BC(s13)   bulk plane: PB1-PB2-PB3 full mesh (30 Mbps); BC = bulk core
  L1   L2    L3   L4    L5   L6    BL(s12)   leaves: pod1 = L1,L2 -> PB1, pod2 = L3,L4 -> PB2, pod3 = L5,L6 -> PB3
 h1,2 h3,4  h5,6 h7,8  h9,10 h11,12 h13,14   BL = border leaf (storage / WAN servers) -> BC
   BC links to PB1, PB2, PB3 (40 Mbps) and BL (20 Mbps)
"""

import argparse
import base64
import json
import os
import time
import urllib.request

from mininet.link import TCLink
from mininet.log import info, setLogLevel
from mininet.net import Mininet
from mininet.node import OVSSwitch, RemoteController
from mininet.topo import Topo

from pdu import PduCLI

from topo_meta import DEFAULT_TOPO, dpid_hex, switch_num, topology_meta

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


class MetaTopo(Topo):
    """Mininet topology generated from topo_meta.topology_meta(kind)."""

    def build(self, kind=DEFAULT_TOPO):
        meta = topology_meta(kind)
        for n in meta["nodes"]:
            if n["role"] == "host":
                continue
            num = switch_num(n["name"])
            self.addSwitch(n["name"], dpid=dpid_hex(num), protocols="OpenFlow13")
        for h in meta["hosts"]:
            num = int(h["name"][1:])
            self.addHost(h["name"], ip=f"{h['ip']}/24", mac="00:00:00:00:00:%02x" % num)
        for lk in meta["links"]:
            opts = dict(cls=TCLink, bw=lk["bw"])
            if lk["kind"] != "access":
                opts.update(delay=lk["delay"], max_queue_size=lk["queue"], use_htb=True)
            self.addLink(lk["a"], lk["b"], **opts)


def build_network(kind=DEFAULT_TOPO, controller_ip="127.0.0.1", controller_port=6653):
    """Instantiate a Mininet instance of the chosen topology connected to ONOS."""
    return Mininet(
        topo=MetaTopo(kind=kind),
        switch=OVSSwitch,
        controller=lambda name: RemoteController(name, ip=controller_ip, port=controller_port),
        link=TCLink,
        autoSetMacs=False,
        autoStaticArp=False,
    )


def wait_for_onos(meta, url="http://127.0.0.1:8181/onos/v1", timeout_s=60):
    """Block until ONOS sees every switch and link (LLDP discovery takes several seconds)."""
    hdr = {"Authorization": "Basic " + base64.b64encode(b"onos:rocks").decode()}

    def get(path):
        req = urllib.request.Request(url + path, headers=hdr)
        return json.load(urllib.request.urlopen(req, timeout=3))

    need_sw, need_links = len(meta["switch_ids"]), meta["expected_links_directed"]
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        try:
            sw = [d for d in get("/devices")["devices"] if d.get("available")]
            lk = [l for l in get("/links")["links"] if l.get("state") == "ACTIVE"]
            info(f"*** ONOS discovery: {len(sw)}/{need_sw} switches, {len(lk)}/{need_links} links\n")
            if len(sw) >= need_sw and len(lk) >= need_links:
                return True
        except Exception as exc:
            info(f"*** waiting for ONOS REST ({exc})\n")
        time.sleep(2)
    return False


LOCK = os.path.join(SCRIPT_DIR, "live", "mininet.pid")


def claim_mininet(owner):
    """Only one Mininet session at a time (two sessions fight over the same OVS switches).
    Also kills traffic processes left behind by an earlier session. Returns False if another session is alive."""
    os.makedirs(os.path.dirname(LOCK), exist_ok=True)
    try:
        with open(LOCK) as f:
            pid, who = f.read().split(maxsplit=1)
        os.kill(int(pid), 0)                       # raises if that process is gone
        if int(pid) != os.getpid():
            print(f"*** ERROR: another Mininet session is running ({who.strip()}, pid {pid}).\n"
                  f"    Exit it first (type 'exit' at its mininet> prompt), then run: sudo mn -c")
            return False
    except (FileNotFoundError, ProcessLookupError, ValueError):
        pass                                        # no lock, or its process is gone (stale)
    import subprocess
    subprocess.run(["pkill", "-f", "traffic_gen.py (client|server)"], check=False)
    subprocess.run(["pkill", "-f", "rtt_probe.py"], check=False)
    with open(LOCK, "w") as f:
        f.write(f"{os.getpid()} {owner}")
    return True


def release_mininet():
    try:
        os.remove(LOCK)
    except OSError:
        pass


def main():
    parser = argparse.ArgumentParser(description="Launch the Task 2 data-center fabric in Mininet")
    parser.add_argument("--controller-ip", default="127.0.0.1")
    parser.add_argument("--controller-port", type=int, default=6653)
    parser.add_argument("--no-probes", action="store_true", help="do not start the background mice RTT probes")
    parser.add_argument("--pingall", action="store_true", help="pingall at startup so ONOS learns all hosts")
    args = parser.parse_args()
    if not claim_mininet("dc_fabric.py"):
        raise SystemExit(1)

    setLogLevel("info")
    meta = topology_meta()
    net = build_network(DEFAULT_TOPO, args.controller_ip, args.controller_port)
    net.start()
    n_sw = len([n for n in meta["nodes"] if n["role"] != "host"])
    info(f"\n*** {meta['title']}: {n_sw} switches, {len(meta['hosts'])} hosts, {len(meta['links'])} links\n")
    info("*** ONOS GUI: http://127.0.0.1:8181/onos/ui (onos / rocks)\n\n")
    if args.pingall:
        if not wait_for_onos(meta):
            info("*** WARNING: ONOS did not discover the full topology; pingall may show losses\n")
        net.pingAll()   # first sweep installs the reactive flows
        net.pingAll()   # second sweep shows steady-state reachability
    probes = []
    if not args.no_probes:
        # Background mice probes (ICMP every 0.2 s) feed the dashboard's latency chart: live/rtt_<src>_<dst>.csv
        os.makedirs(os.path.join(SCRIPT_DIR, "live"), exist_ok=True)
        for a_, b_ in (("h1", "h5"), ("h3", "h9"), ("h7", "h11"), ("h13", "h2")):
            out = os.path.join(SCRIPT_DIR, "live", f"rtt_{a_}_{b_}.csv")
            probes.append(net.get(a_).popen(["python3", os.path.join(SCRIPT_DIR, "rtt_probe.py"), "--dst",
                                             net.get(b_).IP(), "--out", out, "--count", "100000", "--interval", "0.2"]))
        info("*** mice RTT probes running (h1-h5, h3-h9, h7-h11, h13-h2) -> dashboard latency chart\n")
    try:
        PduCLI(net)
    finally:
        for p_ in probes:
            p_.terminate()
        net.stop()
        release_mininet()


if __name__ == "__main__":
    main()
