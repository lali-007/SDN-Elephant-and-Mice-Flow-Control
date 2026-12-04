#!/usr/bin/env python3
"""
Proactive Elephant vs. Mice SDN Flow Scheduler (ONOS 2.7 / OpenFlow 1.3)
========================================================================
Implements closed-loop SDN traffic engineering inspired by:
  - Hedera (Al-Fares et al., NSDI 2010): Central flow statistics polling + global rerouting
  - DevoFlow (Curtis et al., SIGCOMM 2011): Per-flow byte-threshold elephant identification
  - Mahout (Curtis et al., INFOCOM 2011): Protecting latency-sensitive mice from elephant queuing

Control Loop Architecture:
  1. Auto-Configures ONOS ReactiveForwarding (`matchIpv4Address=true`,
     `matchTcpUdpPorts=true`, `flowTimeout=25`) so ONOS installs per-5-tuple
     OpenFlow 1.3 flow entries with independent byte/packet counters.
  2. Dynamically discovers the live topology graph (`devices`, `links`, `hosts`)
     from ONOS REST API — zero hardcoded switch ports or host MAC addresses.
  3. Polls OpenFlow flow tables across all Leaf (ToR) switches and port counters
     across Spine switches every `--poll-interval` seconds (default 0.5 s).
  4. When any 5-tuple TCP/UDP flow exceeds `--threshold-mb` (default 2.0 MB)
     while traversing Primary Express Spine (`s1`), the controller:
       (a) Computes the alternate Secondary Bulk Path avoiding `s1` via BFS.
       (b) Optionally provisions an OpenFlow 1.3 rate-limiting Meter on the
           ingress Leaf switch (`--enable-meter`).
       (c) Installs make-before-break high-priority (`priority=50000`,
           `idleTimeout=20s`) OpenFlow 1.3 rules downstream-first along the
           entire Secondary Bulk Path (`leaf_dst -> ... -> s2 -> leaf_src`).
  5. Continuously monitors Primary Express Spine aggregate throughput (Mbps)
     and raises a Boundary Congestion Alert whenever aggregate primary link
     utilization exceeds 75% despite zero individual flows crossing the
     per-flow byte threshold (the sub-threshold medium-flow swarm boundary case).
"""

import argparse
import collections
import csv
import json
import os
import signal
import sys
import threading
import time
import urllib.parse
import requests
from requests.auth import HTTPBasicAuth

from topo_meta import DEFAULT_TOPO, link_capacity_map, primary_spine_ids, topology_meta, onos_id, switch_num


ONOS_DEFAULT_URL = "http://127.0.0.1:8181/onos/v1"
ONOS_AUTH = HTTPBasicAuth("onos", "rocks")
GET_HEADERS = {"Accept": "application/json"}
POST_HEADERS = {"Content-Type": "application/json", "Accept": "application/json"}

PRIMARY_SPINE_ID = "of:0000000000000001"
ELEPHANT_RULE_PRIORITY = 50000
ELEPHANT_IDLE_TIMEOUT = 20
SCHEDULER_APP_ID = "org.onosproject.rest"


class OnosClient:
    """Lightweight REST client for ONOS 2.7."""

    def __init__(self, base_url=ONOS_DEFAULT_URL, user="onos", password="rocks", timeout=4.0):
        self.base_url = base_url.rstrip("/")
        self.auth = HTTPBasicAuth(user, password)
        self.timeout = timeout
        self.session = requests.Session()
        self.session.auth = self.auth
        self.session.headers.update(GET_HEADERS)

    def get(self, path):
        resp = self.session.get(f"{self.base_url}{path}", timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def post(self, path, payload):
        resp = self.session.post(
            f"{self.base_url}{path}",
            json=payload,
            headers=POST_HEADERS,
            timeout=self.timeout,
        )
        return resp

    def delete(self, path):
        resp = self.session.delete(f"{self.base_url}{path}", timeout=self.timeout)
        return resp

    def configure_5tuple_forwarding(self, flow_timeout=25):
        """Enable 5-tuple matching in ONOS ReactiveForwarding (including matchIcmpFields
        so ICMP pings never install wildcard IP_PROTO rules that swallow TCP flows)
        and 1-second OpenFlow flow/port stats polling."""
        cfg_path = "/configuration/org.onosproject.fwd.ReactiveForwarding"
        payload = {
            "matchIpv4Address": True,
            "matchTcpUdpPorts": True,
            "matchIcmpFields": True,
            "flowTimeout": flow_timeout,
        }
        resp = self.post(cfg_path, payload)
        if resp.status_code not in (200, 201, 204):
            raise RuntimeError(
                f"Failed to configure ReactiveForwarding ({resp.status_code}): {resp.text}"
            )
        # Speed up ONOS OpenFlow flow & port counter polling from default 5 s to 1 s
        self.post(
            "/configuration/org.onosproject.provider.of.flow.impl.OpenFlowRuleProvider",
            {"flowPollFrequency": 1},
        )
        self.post(
            "/configuration/org.onosproject.provider.of.device.impl.OpenFlowDeviceProvider",
            {"portStatsPollFrequency": 1},
        )
        return True

    def clear_scheduler_flows(self, devices, include_reactive=False):
        """Remove any leftover priority=50000 REST flows (and optionally stale reactive
        L2/L3 wildcard flows from org.onosproject.fwd) across `devices`."""
        removed = 0
        for dev in devices:
            try:
                flows = self.get(f"/flows/{urllib.parse.quote(dev, safe='')}").get("flows", [])
            except Exception:
                continue
            for fl in flows:
                app_id = fl.get("appId", "")
                prio = int(fl.get("priority", 0))
                crit_types = {c.get("type") for c in fl.get("selector", {}).get("criteria", [])}
                is_wildcard_fwd = ("org.onosproject.fwd" in app_id) and ("IP_PROTO" not in crit_types)
                if (
                    (prio == ELEPHANT_RULE_PRIORITY and app_id == SCHEDULER_APP_ID)
                    or is_wildcard_fwd
                    or (include_reactive and "org.onosproject.fwd" in app_id)
                ):
                    fid = fl.get("id")
                    if fid:
                        self.delete(f"/flows/{urllib.parse.quote(dev, safe='')}/{fid}")
                        removed += 1
        return removed


def dev_name(dev_id):
    """'of:000000000000000c' -> 's12'"""
    try:
        return "s%d" % int(dev_id.split(":")[1], 16)
    except Exception:
        return dev_id


class TopologyGraph:
    """Dynamic SDN topology model built strictly from ONOS REST APIs."""

    def __init__(self, client: OnosClient, primary_spine_id=PRIMARY_SPINE_ID, primary_spines=None, expected_hosts=8):
        self.client = client
        self.primary_spines = set(primary_spines) if primary_spines else {primary_spine_id}
        self.primary_spine_id = sorted(self.primary_spines)[0]  # backwards compat
        self.expected_hosts = expected_hosts
        self.devices = set()
        # adj[u][v] = out_port on u leading to v
        self.adj = collections.defaultdict(dict)
        # host_by_ip[ip] = (leaf_device_id, access_port, mac)
        self.host_by_ip = {}
        self.leaf_switches = set()
        self.secondary_spines = set()

    def refresh_links(self):
        links = self.client.get("/links").get("links", [])
        adj = collections.defaultdict(dict)
        for lk in links:
            if lk.get("state") != "ACTIVE":
                continue
            src = lk["src"]
            dst = lk["dst"]
            adj[src["device"]][dst["device"]] = str(src["port"])
        self.adj = adj

    def refresh(self):
        devs = self.client.get("/devices").get("devices", [])
        self.devices = {d["id"] for d in devs if d.get("available")}

        self.refresh_links()

        hosts = self.client.get("/hosts").get("hosts", [])
        self.host_by_ip = {}
        self.leaf_switches = set()
        for h in hosts:
            locs = h.get("locations", [])
            ips = h.get("ipAddresses", [])
            if not locs or not ips:
                continue
            dev_id = locs[0]["elementId"]
            port = str(locs[0]["port"])
            mac = h.get("mac", "")
            self.leaf_switches.add(dev_id)
            for ip in ips:
                self.host_by_ip[ip] = (dev_id, port, mac)

        self.secondary_spines = {
            d for d in self.devices if d not in self.primary_spines and d not in self.leaf_switches
        }

    def primary_uplink_port(self, leaf_id):
        """Return one port on `leaf_id` connected to a Primary Express Spine (compat)."""
        ports = self.primary_uplink_ports(leaf_id)
        return sorted(ports)[0] if ports else None

    def primary_uplink_ports(self, leaf_id):
        """All ports on `leaf_id` leading to a Primary Express Spine."""
        return {p for nxt, p in self.adj.get(leaf_id, {}).items() if nxt in self.primary_spines}

    def find_secondary_paths(self, src_leaf, dst_leaf, max_nodes=6):
        """All simple paths src->dst that avoid every Primary Spine and never transit another leaf."""
        if src_leaf == dst_leaf:
            return []
        paths = []

        def dfs(node, path):
            if len(path) > max_nodes:
                return
            for nxt in sorted(self.adj.get(node, {}).keys()):
                if nxt in path or nxt in self.primary_spines:
                    continue
                if nxt == dst_leaf:
                    paths.append(path + [nxt])
                elif nxt not in self.leaf_switches:
                    dfs(nxt, path + [nxt])

        dfs(src_leaf, [src_leaf])
        paths.sort(key=len)
        return paths

    def find_secondary_path(self, src_leaf, dst_leaf):
        """Shortest secondary path strictly avoiding Primary Spines (compat helper)."""
        paths = self.find_secondary_paths(src_leaf, dst_leaf)
        return paths[0] if paths else None


def parse_5tuple_flow(flow):
    """Extract a normalized 5-tuple dict from an ONOS flow entry, or None if not TCP/UDP."""
    criteria = {c.get("type"): c for c in flow.get("selector", {}).get("criteria", [])}
    if "IPV4_SRC" not in criteria or "IPV4_DST" not in criteria or "IP_PROTO" not in criteria:
        return None

    proto = int(criteria["IP_PROTO"].get("protocol", 0))
    if proto == 6:  # TCP
        if "TCP_SRC" not in criteria or "TCP_DST" not in criteria:
            return None
        sport = int(criteria["TCP_SRC"]["tcpPort"])
        dport = int(criteria["TCP_DST"]["tcpPort"])
    elif proto == 17:  # UDP
        if "UDP_SRC" not in criteria or "UDP_DST" not in criteria:
            return None
        sport = int(criteria["UDP_SRC"]["udpPort"])
        dport = int(criteria["UDP_DST"]["udpPort"])
    else:
        return None

    src_ip = criteria["IPV4_SRC"]["ip"].split("/")[0]
    dst_ip = criteria["IPV4_DST"]["ip"].split("/")[0]

    out_ports = [
        str(ins["port"])
        for ins in flow.get("treatment", {}).get("instructions", [])
        if ins.get("type") == "OUTPUT"
    ]
    return {
        "src_ip": src_ip,
        "dst_ip": dst_ip,
        "proto": proto,
        "sport": sport,
        "dport": dport,
        "bytes": int(flow.get("bytes", 0)),
        "packets": int(flow.get("packets", 0)),
        "life": int(flow.get("life", 0)),
        "priority": int(flow.get("priority", 0)),
        "out_ports": out_ports,
        "key": (src_ip, dst_ip, proto, sport, dport),
    }


def build_5tuple_criteria(ft):
    """Build ONOS 2.7 OpenFlow 1.3 selector criteria for an exact 5-tuple."""
    criteria = [
        {"type": "ETH_TYPE", "ethType": "0x800"},
        {"type": "IPV4_SRC", "ip": f"{ft['src_ip']}/32"},
        {"type": "IPV4_DST", "ip": f"{ft['dst_ip']}/32"},
        {"type": "IP_PROTO", "protocol": ft["proto"]},
    ]
    if ft["proto"] == 6:
        criteria.append({"type": "TCP_SRC", "tcpPort": ft["sport"]})
        criteria.append({"type": "TCP_DST", "tcpPort": ft["dport"]})
    elif ft["proto"] == 17:
        criteria.append({"type": "UDP_SRC", "udpPort": ft["sport"]})
        criteria.append({"type": "UDP_DST", "udpPort": ft["dport"]})
    return criteria




class ElephantFlowScheduler:
    """Closed-loop Proactive Elephant vs. Mice SDN Controller Application.

    Control functions (all driven only by ONOS REST telemetry):
      1. Per-5-tuple byte-threshold elephant detection (DevoFlow / Hedera style).
      2. Adaptive threshold + top-K shedding: when primary-plane link utilisation crosses `congest_high`, the
         byte threshold drops to `adaptive_threshold_mb` and up to K heaviest flows are demoted per poll
         (mitigates the sub-threshold "swarm" boundary case).
      3. Multi-path, least-loaded bulk path selection with make-before-break installation.
      4. Optional OpenFlow 1.3 rate-limiting meters on demoted flows.
      5. Flow release when a demoted flow goes idle/finishes (frees bulk-path accounting).
      6. Link-failure detection and automatic reroute of demoted flows (or fallback to reactive forwarding).
      7. Live state export (JSON) consumed by dashboard.py.
    """

    def __init__(
        self,
        onos_url=ONOS_DEFAULT_URL,
        threshold_mb=2.0,
        poll_interval=0.5,
        primary_capacity_mbps=20.0,
        enable_meter=False,
        meter_kbps=15000,
        telemetry_csv=None,
        events_json=None,
        quiet=False,
        topo_kind=DEFAULT_TOPO,
        adaptive=False,
        adaptive_threshold_mb=0.3,
        congest_high=0.7,
        congest_low=0.4,
        topk=4,
        repromote_idle_s=5.0,
        live_state=None,
        link_refresh_s=2.0,
    ):
        self.client = OnosClient(onos_url)
        self.topo_kind = topo_kind
        self.meta = topology_meta(topo_kind)
        self.topo = TopologyGraph(
            self.client,
            primary_spines=primary_spine_ids(topo_kind),
            expected_hosts=self.meta["expected_hosts"],
        )
        self.link_caps = link_capacity_map(topo_kind)
        self.threshold_mb = float(threshold_mb)
        self.threshold_bytes = int(self.threshold_mb * 1_000_000)
        self.poll_interval = float(poll_interval)
        self.primary_capacity_mbps = float(primary_capacity_mbps)
        self.enable_meter = bool(enable_meter)
        self.meter_kbps = int(meter_kbps)
        self.telemetry_csv = telemetry_csv
        self.events_json = events_json
        self.quiet = quiet

        self.adaptive = bool(adaptive)
        self.adaptive_threshold_mb = float(adaptive_threshold_mb)
        self.adaptive_threshold_bytes = int(self.adaptive_threshold_mb * 1_000_000)
        self.congest_high = float(congest_high)
        self.congest_low = float(congest_low)
        self.topk = int(topk)
        self.repromote_idle_s = float(repromote_idle_s)
        self.live_state = live_state
        self.link_refresh_s = float(link_refresh_s)

        # Active demoted flows: flow_key -> event dict (JSON-serialisable)
        self.demoted_flows = {}
        # Runtime-only state per demoted flow (path, last byte change, ...)
        self.demoted_rt = {}
        # Number of demoted flows currently assigned to each directed link
        self.link_load = collections.defaultdict(int)
        # Meter cache per ingress leaf device
        self.device_meters = {}
        # Previous port byte snapshot for computing live Mbps link utilization
        self.prev_port_stats = {}
        self.prev_stats_ts = None
        self.last_primary_mbps = 0.0
        self.last_secondary_mbps = 0.0
        self.last_primary_drops = 0
        self.link_mbps = {}
        self.primary_max_util = 0.0
        self.bulk_max_util = 0.0
        # Per-flow rate tracking
        self.prev_flow = {}
        self.flow_rate = {}
        # key -> byte count of the original rule when the flow was released (stale-counter guard)
        self.released_bytes = {}
        # key -> latest byte count seen on the ORIGINAL (reactive) rule; ONOS stats lag, so it keeps growing after demotion
        self.reactive_bytes = {}

        self.congested = False
        self.low_count = 0
        self.last_link_refresh = 0.0

        self.events = []          # demotions (kept for compatibility with run_experiments.py)
        self.control_events = []   # releases, reroutes, link up/down, congestion mode changes
        self.feed = collections.deque(maxlen=80)
        self.flow_rows = []
        self.telemetry_rows = []
        self.start_ts = None
        self.start_wall = None
        self.running = True

    # ------------------------------------------------------------------
    def log(self, msg):
        if not self.quiet:
            print(msg, flush=True)

    def note(self, kind, msg, elapsed=None, **extra):
        """Record a control-plane event for the live dashboard + saved JSON."""
        if elapsed is None and self.start_ts is not None:
            elapsed = time.monotonic() - self.start_ts
        rec = {"t": round(elapsed or 0.0, 2), "epoch": time.time(), "kind": kind, "msg": msg}
        rec.update(extra)
        self.feed.append(rec)
        self.control_events.append(rec)

    # ------------------------------------------------------------------
    def ensure_meter(self, device_id):
        """Provision a reusable OpenFlow 1.3 DROP-band rate-limiting meter on `device_id`."""
        if not self.enable_meter:
            return None
        if device_id in self.device_meters:
            return self.device_meters[device_id]
        payload = {
            "deviceId": device_id,
            "unit": "KB_PER_SEC",
            "burst": True,
            "bands": [
                {
                    "type": "DROP",
                    "rate": self.meter_kbps,
                    "burstSize": max(500, self.meter_kbps // 10),
                }
            ],
        }
        try:
            resp = self.client.post(f"/meters/{urllib.parse.quote(device_id, safe='')}", payload)
            if resp.status_code in (200, 201) and resp.headers.get("Location"):
                mid = resp.headers["Location"].rstrip("/").split("/")[-1]
                self.device_meters[device_id] = mid
                self.log(f"[METER] Provisioned OpenFlow 1.3 Meter #{mid} ({self.meter_kbps} kbps) on {device_id}")
                return mid
        except Exception as exc:
            self.log(f"[WARN] Could not provision meter on {device_id}: {exc}")
        return None

    # ------------------------------------------------------------------
    def install_secondary_path_rules(self, ft, path, dst_access_port):
        """
        Make-before-break installation of 5-tuple OpenFlow 1.3 rules along `path`.
        Installs downstream hops FIRST (leaf_dst -> ... -> bulk) and ingress `leaf_src`
        LAST so zero packets are dropped mid-transition.
        """
        t0 = time.monotonic()
        criteria = build_5tuple_criteria(ft)
        hop_instructions = []
        for idx, dev in enumerate(path):
            if idx < len(path) - 1:
                nxt = path[idx + 1]
                out_port = self.topo.adj[dev][nxt]
            else:
                out_port = dst_access_port
            hop_instructions.append((dev, out_port))

        ingress_dev = path[0]
        meter_id = self.ensure_meter(ingress_dev) if self.enable_meter else None

        installed_ok = 0
        for dev, out_port in reversed(hop_instructions):
            instructions = [{"type": "OUTPUT", "port": str(out_port)}]
            if dev == ingress_dev and meter_id is not None:
                instructions.insert(0, {"type": "METER", "meterId": str(meter_id)})

            payload = {
                "priority": ELEPHANT_RULE_PRIORITY,
                "timeout": ELEPHANT_IDLE_TIMEOUT,
                "isPermanent": False,
                "deviceId": dev,
                "treatment": {"instructions": instructions},
                "selector": {"criteria": criteria},
            }
            resp = self.client.post(
                f"/flows/{urllib.parse.quote(dev, safe='')}?appId={SCHEDULER_APP_ID}",
                payload,
            )
            if resp.status_code not in (200, 201) and dev == ingress_dev and meter_id is not None:
                payload["treatment"]["instructions"] = [{"type": "OUTPUT", "port": str(out_port)}]
                resp = self.client.post(
                    f"/flows/{urllib.parse.quote(dev, safe='')}?appId={SCHEDULER_APP_ID}",
                    payload,
                )
            if resp.status_code in (200, 201):
                installed_ok += 1

        install_ms = (time.monotonic() - t0) * 1000.0
        return installed_ok == len(hop_instructions), install_ms

    def remove_flow_rules(self, path, key):
        """Delete the scheduler's priority-50000 rules for 5-tuple `key` on every device of `path`."""
        for dev in path:
            try:
                flows = self.client.get(f"/flows/{urllib.parse.quote(dev, safe='')}").get("flows", [])
            except Exception:
                continue
            for fl in flows:
                if int(fl.get("priority", 0)) != ELEPHANT_RULE_PRIORITY or fl.get("appId") != SCHEDULER_APP_ID:
                    continue
                ft = parse_5tuple_flow(fl)
                if ft and ft["key"] == key and fl.get("id"):
                    try:
                        self.client.delete(f"/flows/{urllib.parse.quote(dev, safe='')}/{fl['id']}")
                    except Exception:
                        pass

    # ------------------------------------------------------------------
    def _path_links(self, path):
        return list(zip(path[:-1], path[1:]))

    def _path_score(self, path):
        """Least-loaded selection: only the inner (shared) links discriminate between candidate paths."""
        links = self._path_links(path)
        inner = links[1:-1]
        norm = [self.link_load[l] * 20.0 / max(self.link_caps.get(l, 20.0), 1.0) for l in inner]
        util = [self.link_mbps.get(l, 0.0) / max(self.link_caps.get(l, 20.0), 1.0) for l in links]
        return (max(norm) if norm else 0.0, sum(norm), len(path), max(util) if util else 0.0)

    def choose_path(self, src_leaf, dst_leaf):
        paths = self.topo.find_secondary_paths(src_leaf, dst_leaf)
        if not paths:
            return None
        return min(paths, key=self._path_score)

    def demote(self, ft, src_leaf, dst_leaf, dst_access_port, elapsed, reason):
        sec_path = self.choose_path(src_leaf, dst_leaf)
        if not sec_path:
            return False
        ok, install_ms = self.install_secondary_path_rules(ft, sec_path, dst_access_port)
        if not ok:
            return False
        for l in self._path_links(sec_path):
            self.link_load[l] += 1
        flow_mb = ft["bytes"] / 1_000_000.0
        evt = {
            "elapsed_s": round(elapsed, 3),
            "timestamp": time.time(),
            "src_ip": ft["src_ip"],
            "dst_ip": ft["dst_ip"],
            "proto": ft["proto"],
            "sport": ft["sport"],
            "dport": ft["dport"],
            "bytes_at_detection": ft["bytes"],
            "mb_at_detection": round(flow_mb, 3),
            "secondary_path": sec_path,
            "install_latency_ms": round(install_ms, 2),
            "reason": reason,
        }
        self.demoted_flows[ft["key"]] = evt
        now = time.monotonic()
        self.demoted_rt[ft["key"]] = {
            "path": sec_path,
            "src_leaf": src_leaf,
            "dst_leaf": dst_leaf,
            "dst_port": dst_access_port,
            "last_bytes": 0,
            "last_change": now,
            "installed": now,
            "base_bytes": ft["bytes"],
            "ft": ft,
        }
        self.events.append(evt)
        proto_name = "TCP" if ft["proto"] == 6 else "UDP"
        path_str = " -> ".join(dev_name(d) for d in sec_path)
        self.log(
            f"\n[ELEPHANT DETECTED t={elapsed:5.1f}s] {proto_name} {ft['src_ip']}:{ft['sport']} -> "
            f"{ft['dst_ip']}:{ft['dport']} ({flow_mb:.2f} MB, {reason})"
        )
        self.log(f"   [ACTION] Demoted to bulk path [{path_str}] ({len(sec_path)} switches in {install_ms:.1f} ms)")
        self.note(
            "demote",
            f"{ft['src_ip']}:{ft['sport']}→{ft['dst_ip']}:{ft['dport']} {flow_mb:.2f} MB ⇒ {path_str} ({reason})",
            elapsed,
        )
        return True

    def release(self, key, reason, elapsed):
        rt = self.demoted_rt.pop(key, None)
        evt = self.demoted_flows.pop(key, None)
        if evt:
            self.released_bytes[key] = max(evt.get('bytes_at_detection', 0), self.reactive_bytes.get(key, 0))
        if rt:
            for l in self._path_links(rt["path"]):
                self.link_load[l] = max(0, self.link_load[l] - 1)
            if reason != "rules expired":
                self.remove_flow_rules(rt["path"], key)
        if evt:
            self.note(
                "release",
                f"{evt['src_ip']}:{evt['sport']}→{evt['dst_ip']}:{evt['dport']} released ({reason})",
                elapsed,
            )

    # ------------------------------------------------------------------
    def refresh_links_and_check(self, elapsed):
        """Refresh link state; announce link up/down; reroute demoted flows whose path broke."""
        before = {(u, v) for u, nb in self.topo.adj.items() for v in nb}
        try:
            self.topo.refresh_links()
        except Exception:
            return
        after = {(u, v) for u, nb in self.topo.adj.items() for v in nb}
        for u, v in sorted(before - after):
            if u < v:
                self.log(f"\n[LINK DOWN t={elapsed:5.1f}s] {dev_name(u)} <-> {dev_name(v)}")
                self.note("link_down", f"LINK DOWN {dev_name(u)}↔{dev_name(v)}", elapsed)
        for u, v in sorted(after - before):
            if u < v and before:
                self.note("link_up", f"LINK UP {dev_name(u)}↔{dev_name(v)}", elapsed)

        for key in list(self.demoted_rt.keys()):
            rt = self.demoted_rt[key]
            broken = [l for l in self._path_links(rt["path"]) if l[1] not in self.topo.adj.get(l[0], {})]
            if not broken:
                continue
            t0 = time.monotonic()
            old_path = rt["path"]
            for l in self._path_links(old_path):
                self.link_load[l] = max(0, self.link_load[l] - 1)
            self.remove_flow_rules(old_path, key)
            new_path = self.choose_path(rt["src_leaf"], rt["dst_leaf"])
            ft = rt["ft"]
            if new_path:
                ok, ms = self.install_secondary_path_rules(ft, new_path, rt["dst_port"])
            else:
                ok, ms = False, 0.0
            evt = self.demoted_flows.get(key, {})
            label = f"{ft['src_ip']}:{ft['sport']}→{ft['dst_ip']}:{ft['dport']}"
            if ok:
                for l in self._path_links(new_path):
                    self.link_load[l] += 1
                rt["path"] = new_path
                rt["last_change"] = time.monotonic()
                if evt:
                    evt["secondary_path"] = new_path
                path_str = " -> ".join(dev_name(d) for d in new_path)
                self.log(f"[REROUTE t={elapsed:5.1f}s] {label} => [{path_str}] in {(time.monotonic()-t0)*1000:.0f} ms")
                self.note("reroute", f"REROUTE {label} ⇒ {path_str}", elapsed,
                          reroute_ms=round((time.monotonic() - t0) * 1000.0, 1))
            else:
                self.demoted_rt.pop(key, None)
                self.demoted_flows.pop(key, None)
                self.log(f"[FALLBACK t={elapsed:5.1f}s] {label}: no alternate bulk path, back to reactive forwarding")
                self.note("fallback", f"FALLBACK {label}: no bulk path, reactive forwarding resumes", elapsed)

    # ------------------------------------------------------------------
    def _cap(self, link):
        return max(self.link_caps.get(link, 20.0), 1.0)

    def sample_spine_utilization_mbps(self):
        """Compute live aggregate Mbps on Primary spine(s) and Secondary Bulk Core, plus per-link rates."""
        now = time.monotonic()
        current_bytes = {}
        try:
            stats_all = self.client.get("/statistics/ports").get("statistics", [])
        except Exception:
            return self.last_primary_mbps, self.last_secondary_mbps, self.last_primary_drops

        for entry in stats_all:
            dev = entry["device"]
            for p in entry.get("ports", []):
                key = (dev, str(p["port"]))
                current_bytes[key] = (
                    int(p.get("bytesSent", 0)),
                    int(p.get("bytesReceived", 0)),
                    int(p.get("packetsTxDropped", 0)),
                )

        if self.prev_stats_ts is None:
            self.prev_port_stats = current_bytes
            self.prev_stats_ts = now
            return 0.0, 0.0, 0

        # ONOS portStatsPollFrequency updates once per second; keep previous reading on half-second polls
        if current_bytes == self.prev_port_stats and (now - self.prev_stats_ts) < 1.2:
            return self.last_primary_mbps, self.last_secondary_mbps, self.last_primary_drops

        # Counters only advance on ONOS's 1 s stats poll, so a change always covers whole seconds of traffic.
        # Dividing by our own 0.5 s poll gap would double the rate (e.g. 194 % on a 20 Mbps link).
        dt = max(1.0, round(now - self.prev_stats_ts))
        primary_tx_bytes = 0
        primary_drops = 0
        secondary_tx_bytes = 0
        port_rate = {}

        for (dev, port), (tx, rx, drops) in current_bytes.items():
            prev_tx, prev_rx, prev_drops = self.prev_port_stats.get((dev, port), (tx, rx, drops))
            d_tx = max(0, tx - prev_tx)
            d_drops = max(0, drops - prev_drops)
            port_rate[(dev, port)] = (d_tx * 8.0) / (dt * 1_000_000.0)
            if dev in self.topo.primary_spines:
                primary_tx_bytes += d_tx
                primary_drops += d_drops
            elif dev in self.topo.secondary_spines:
                secondary_tx_bytes += d_tx

        self.prev_port_stats = current_bytes
        self.prev_stats_ts = now

        # Directed link rates (tx on the sending port) + max utilisation per plane
        link_mbps = {}
        pmax = 0.0
        bmax = 0.0
        for u, nbrs in self.topo.adj.items():
            for v, port in nbrs.items():
                rate = port_rate.get((u, port), 0.0)
                link_mbps[(u, v)] = rate
                util = rate / self._cap((u, v))
                if u in self.topo.primary_spines or v in self.topo.primary_spines:
                    pmax = max(pmax, util)
                else:
                    bmax = max(bmax, util)
        self.link_mbps = link_mbps
        self.primary_max_util = pmax
        self.bulk_max_util = bmax

        primary_mbps = (primary_tx_bytes * 8.0) / (dt * 1_000_000.0)
        n_sec = max(1, len(self.topo.secondary_spines))
        secondary_mbps = (secondary_tx_bytes * 8.0) / (dt * 1_000_000.0 * n_sec)
        self.last_primary_mbps = primary_mbps
        self.last_secondary_mbps = secondary_mbps
        self.last_primary_drops = primary_drops
        return primary_mbps, secondary_mbps, primary_drops

    # ------------------------------------------------------------------
    def setup(self):
        """Initialize ONOS 5-tuple forwarding and discover the live topology."""
        self.log("[INIT] Configuring ONOS ReactiveForwarding for 5-tuple OpenFlow granularity...")
        self.client.configure_5tuple_forwarding(flow_timeout=25)
        self.topo.refresh()
        removed = self.client.clear_scheduler_flows(self.topo.devices)
        if removed:
            self.log(f"[INIT] Cleared {removed} stale priority-{ELEPHANT_RULE_PRIORITY} rules.")
        self.log(
            f"[TOPO:{self.topo_kind}] Discovered {len(self.topo.devices)} switches "
            f"(Primary={sorted(dev_name(d) for d in self.topo.primary_spines)}, "
            f"Bulk={sorted(dev_name(d) for d in self.topo.secondary_spines)}, "
            f"Leaves={sorted(dev_name(d) for d in self.topo.leaf_switches)}) and "
            f"{len(self.topo.host_by_ip)} hosts."
        )
        self.log(
            f"[INFO] Threshold = {self.threshold_mb:.2f} MB | Poll = {self.poll_interval:.2f} s | "
            f"Meter = {'ON' if self.enable_meter else 'OFF'} | "
            f"Adaptive = {'ON (%.2f MB, top-%d, high=%.0f%%)' % (self.adaptive_threshold_mb, self.topk, self.congest_high*100) if self.adaptive else 'OFF'}"
        )
        self.note("info", f"Controller started: threshold={self.threshold_mb:g} MB, "
                          f"adaptive={'on' if self.adaptive else 'off'}, meter={'on' if self.enable_meter else 'off'}", 0.0)

    def _update_congestion_mode(self, elapsed):
        if not self.adaptive:
            return
        u = self.primary_max_util
        if not self.congested and u >= self.congest_high:
            self.congested = True
            self.low_count = 0
            self.log(f"\n[ADAPTIVE t={elapsed:5.1f}s] Primary link util {u*100:.0f}% >= {self.congest_high*100:.0f}% "
                     f"-> threshold {self.threshold_mb:g} MB -> {self.adaptive_threshold_mb:g} MB, top-{self.topk}/poll")
            self.note("mode", f"CONGESTION: primary link util {u*100:.0f}% ⇒ adaptive threshold "
                              f"{self.adaptive_threshold_mb:g} MB (top-{self.topk}/poll)", elapsed)
        elif self.congested:
            if u < self.congest_low:
                self.low_count += 1
                if self.low_count >= 3:
                    self.congested = False
                    self.note("mode", f"Congestion cleared (util {u*100:.0f}%) ⇒ threshold back to "
                                      f"{self.threshold_mb:g} MB", elapsed)
            else:
                self.low_count = 0

    # ------------------------------------------------------------------
    def poll_once(self):
        """Execute one closed-loop telemetry + detection + actuation cycle."""
        now = time.monotonic()
        elapsed = now - self.start_ts

        if len(self.topo.host_by_ip) < self.topo.expected_hosts:
            try:
                self.topo.refresh()
            except Exception:
                pass
        elif now - self.last_link_refresh >= self.link_refresh_s:
            self.last_link_refresh = now
            self.refresh_links_and_check(elapsed)

        # Telemetry first so detection uses the freshest link utilisation
        primary_mbps, secondary_mbps, primary_drops = self.sample_spine_utilization_mbps()
        self._update_congestion_mode(elapsed)
        eff_threshold_bytes = (
            self.adaptive_threshold_bytes if (self.adaptive and self.congested) else self.threshold_bytes
        )

        active_5tuple_keys = set()
        rows = {}
        candidates = []
        max_primary_flow_mb = 0.0

        for leaf_id in sorted(self.topo.leaf_switches):
            prim_ports = self.topo.primary_uplink_ports(leaf_id)
            if not prim_ports:
                continue
            try:
                flows = self.client.get(f"/flows/{urllib.parse.quote(leaf_id, safe='')}").get("flows", [])
            except Exception:
                continue

            for raw_flow in flows:
                ft = parse_5tuple_flow(raw_flow)
                if ft is None:
                    continue
                src_info = self.topo.host_by_ip.get(ft["src_ip"])
                dst_info = self.topo.host_by_ip.get(ft["dst_ip"])
                if not src_info or not dst_info:
                    continue
                src_leaf, _, _ = src_info
                dst_leaf, dst_access_port, _ = dst_info
                if src_leaf != leaf_id or src_leaf == dst_leaf:
                    continue

                key = ft["key"]
                active_5tuple_keys.add(key)
                flow_mb = ft["bytes"] / 1_000_000.0

                is_override = ft["priority"] >= ELEPHANT_RULE_PRIORITY
                # Per-flow rate from successive byte counters of the rule that currently carries the flow.
                # A demoted flow has two rules (stale reactive + override); mixing them gave negative rates.
                carrying = is_override if key in self.demoted_flows else not is_override
                if carrying:
                    pb = self.prev_flow.get(key)
                    if pb is None:
                        self.prev_flow[key] = (ft["bytes"], now)
                        self.flow_rate.setdefault(key, 0.0)
                    elif ft["bytes"] > pb[0]:
                        dt = max(now - pb[1], 1e-3)
                        self.flow_rate[key] = (ft["bytes"] - pb[0]) * 8.0 / dt / 1e6
                        self.prev_flow[key] = (ft["bytes"], now)
                    elif now - pb[1] > 2.5:
                        self.flow_rate[key] = 0.0
                        if ft["bytes"] < pb[0]:
                            self.prev_flow[key] = (ft["bytes"], now)  # counter reset (rule reinstalled)

                if not is_override:
                    self.reactive_bytes[key] = max(self.reactive_bytes.get(key, 0), ft["bytes"])
                if is_override and key in self.demoted_rt:
                    rt = self.demoted_rt[key]
                    if ft["bytes"] > rt["last_bytes"]:
                        rt["last_bytes"] = ft["bytes"]
                        rt["last_change"] = now

                # Dashboard row (override rule wins over the original reactive rule)
                if key in self.demoted_flows:
                    rt = self.demoted_rt.get(key, {})
                    total_mb = (self.demoted_flows[key]["bytes_at_detection"] + rt.get("last_bytes", 0)) / 1e6
                    rows[key] = {
                        "src": ft["src_ip"], "dst": ft["dst_ip"], "sport": ft["sport"], "dport": ft["dport"],
                        "mb": round(total_mb, 2), "mbps": round(self.flow_rate.get(key, 0.0), 2),
                        "cls": "elephant",
                        "path": " → ".join(dev_name(d) for d in rt.get("path", [])),
                    }
                elif not is_override:
                    cls = "medium" if ft["bytes"] >= 100_000 else "mouse"
                    rows[key] = {
                        "src": ft["src_ip"], "dst": ft["dst_ip"], "sport": ft["sport"], "dport": ft["dport"],
                        "mb": round(flow_mb, 2), "mbps": round(self.flow_rate.get(key, 0.0), 2),
                        "cls": cls, "path": "express",
                    }

                on_primary = bool(prim_ports & set(ft["out_ports"])) and not is_override
                if on_primary and flow_mb > max_primary_flow_mb:
                    max_primary_flow_mb = flow_mb
                rel = self.released_bytes.get(key)
                if rel is not None and ft["bytes"] > rel + 200_000:
                    self.released_bytes.pop(key, None)   # genuinely sending again
                    rel = None
                if (on_primary and ft["bytes"] >= eff_threshold_bytes and key not in self.demoted_flows
                        and rel is None):
                    candidates.append((ft["bytes"], ft, src_leaf, dst_leaf, dst_access_port))

        # ---- actuation: heaviest first; top-K only while adaptive-congested -------------------------
        candidates.sort(key=lambda c: c[0], reverse=True)
        limited = self.adaptive and self.congested
        if limited:
            candidates = candidates[: self.topk]
        new_demotions = 0
        for nbytes, ft, src_leaf, dst_leaf, dst_port in candidates:
            reason = "byte-threshold" if nbytes >= self.threshold_bytes else "adaptive-congestion"
            if self.demote(ft, src_leaf, dst_leaf, dst_port, elapsed, reason):
                new_demotions += 1

        # ---- release idle / finished demoted flows, drop expired ones --------------------------------
        for key in list(self.demoted_rt.keys()):
            rt = self.demoted_rt[key]
            if now - rt["installed"] > self.repromote_idle_s and now - rt["last_change"] > self.repromote_idle_s:
                self.release(key, "flow finished / idle", elapsed)
        for key in list(self.demoted_flows.keys()):
            v = self.demoted_flows[key]
            if key not in active_5tuple_keys and (elapsed - v["elapsed_s"]) > (ELEPHANT_IDLE_TIMEOUT + 5):
                self.release(key, "rules expired", elapsed)

        # Forget bookkeeping for flows that vanished
        for key in [k for k in self.prev_flow if k not in active_5tuple_keys]:
            if now - self.prev_flow[key][1] > 30:
                self.prev_flow.pop(key, None)
                self.flow_rate.pop(key, None)

        boundary_alert = (
            (self.primary_max_util >= 0.75 or primary_mbps >= 0.75 * self.primary_capacity_mbps)
            and new_demotions == 0
            and len(self.demoted_flows) == 0
            and len(active_5tuple_keys) >= 6
        )

        row = {
            "elapsed_s": round(elapsed, 2),
            "primary_spine_mbps": round(primary_mbps, 2),
            "secondary_spine_mbps": round(secondary_mbps, 2),
            "primary_tx_drops": primary_drops,
            "active_5tuple_flows": len(active_5tuple_keys),
            "max_primary_flow_mb": round(max_primary_flow_mb, 3),
            "demoted_elephants_total": len(self.events),
            "demoted_elephants_active": len(self.demoted_flows),
            "boundary_congestion_alert": int(boundary_alert),
            "primary_max_link_util": round(self.primary_max_util, 3),
            "bulk_max_link_util": round(self.bulk_max_util, 3),
            "threshold_in_force_mb": round(eff_threshold_bytes / 1e6, 3),
            "congested_mode": int(self.congested),
        }
        self.telemetry_rows.append(row)

        self.flow_rows = sorted(rows.values(), key=lambda r: r["mb"], reverse=True)[:20]
        self._write_live_state(elapsed, row, eff_threshold_bytes, boundary_alert)

        if not self.quiet:
            tag = " [!! BOUNDARY CONGESTION: SUB-THRESHOLD SWARM !!]" if boundary_alert else ""
            if self.adaptive and self.congested:
                tag += " [ADAPTIVE]"
            sys.stdout.write(
                f"\r[t={elapsed:5.1f}s] Primary={primary_mbps:5.1f} Mbps (max link {self.primary_max_util*100:3.0f}%) | "
                f"Bulk={secondary_mbps:5.1f} Mbps | 5-tuples={len(active_5tuple_keys):2d} | "
                f"Demoted={len(self.events)} (active {len(self.demoted_flows)}){tag}      "
            )
            sys.stdout.flush()

        return row

    # ------------------------------------------------------------------
    def _write_live_state(self, elapsed, row, eff_threshold_bytes, boundary_alert):
        links = []
        down = 0
        seen = set()
        for lk in self.meta["links"]:
            if lk["kind"] == "access":
                continue
            a, b = onos_id(switch_num(lk["a"])), onos_id(switch_num(lk["b"]))
            seen.add((a, b))
            up = b in self.topo.adj.get(a, {}) and a in self.topo.adj.get(b, {})
            if not up and self.topo.adj:
                down += 1
            mbps = max(self.link_mbps.get((a, b), 0.0), self.link_mbps.get((b, a), 0.0))
            links.append({
                "a": lk["a"], "b": lk["b"], "kind": lk["kind"], "cap": lk["bw"],
                "mbps": round(mbps, 2), "util": round(mbps / max(lk["bw"], 1), 3),
                "up": bool(up) if self.topo.adj else True,
            })
        state = {
            "topo": self.topo_kind,
            "t": round(elapsed, 2),
            "epoch": time.time(),
            "start_epoch": self.start_wall,
            "mode": "ADAPTIVE-CONGESTED" if (self.adaptive and self.congested) else "NORMAL",
            "adaptive": self.adaptive,
            "threshold_mb": round(eff_threshold_bytes / 1e6, 3),
            "base_threshold_mb": self.threshold_mb,
            "primary_max_util": round(self.primary_max_util, 3),
            "bulk_max_util": round(self.bulk_max_util, 3),
            "primary_mbps": row["primary_spine_mbps"],
            "bulk_mbps": row["secondary_spine_mbps"],
            "demoted_total": len(self.events),
            "demoted_active": len(self.demoted_flows),
            "active_flows": row["active_5tuple_flows"],
            "boundary_alert": bool(boundary_alert),
            "links_down": down,
            "links": links,
            "flows": self.flow_rows,
            "events": list(self.feed)[-40:],
        }
        if self.live_state:
            try:
                os.makedirs(os.path.dirname(os.path.abspath(self.live_state)), exist_ok=True)
                tmp = self.live_state + ".tmp"
                with open(tmp, "w") as f:
                    json.dump(state, f)
                os.replace(tmp, self.live_state)
            except Exception:
                pass

    def save_outputs(self):
        if self.telemetry_csv and self.telemetry_rows:
            os.makedirs(os.path.dirname(os.path.abspath(self.telemetry_csv)), exist_ok=True)
            with open(self.telemetry_csv, "w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(self.telemetry_rows[0].keys()))
                writer.writeheader()
                writer.writerows(self.telemetry_rows)
        if self.events_json:
            os.makedirs(os.path.dirname(os.path.abspath(self.events_json)), exist_ok=True)
            with open(self.events_json, "w") as f:
                json.dump(
                    {
                        "threshold_mb": self.threshold_mb,
                        "poll_interval_s": self.poll_interval,
                        "enable_meter": self.enable_meter,
                        "adaptive": self.adaptive,
                        "topo": self.topo_kind,
                        "start_epoch": self.start_wall,
                        "total_demotions": len(self.events),
                        "events": self.events,
                        "control_events": self.control_events,
                    },
                    f,
                    indent=2,
                )

    def run(self, duration=None):
        self.setup()
        self.start_ts = time.monotonic()
        self.start_wall = time.time()

        def _handle_signal(signum, frame):
            self.running = False

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)

        try:
            while self.running:
                loop_start = time.monotonic()
                try:
                    self.poll_once()
                except requests.RequestException as exc:
                    self.log(f"\n[WARN] ONOS REST error: {exc}")
                if duration is not None and (time.monotonic() - self.start_ts) >= duration:
                    break
                sleep_for = self.poll_interval - (time.monotonic() - loop_start)
                if sleep_for > 0:
                    time.sleep(sleep_for)
        finally:
            self.save_outputs()
            self.log(f"\n[STOP] Scheduler stopped. Total elephants demoted: {len(self.events)}")


def main():
    parser = argparse.ArgumentParser(
        description="Proactive Elephant vs. Mice SDN Flow Scheduler for ONOS 2.7"
    )
    parser.add_argument("--onos-url", default=ONOS_DEFAULT_URL, help="ONOS REST base URL")
    parser.add_argument("--threshold-mb", type=float, default=50.0, help="Per-flow elephant byte threshold in MB")
    parser.add_argument("--poll-interval", type=float, default=0.5, help="Polling interval in seconds")
    parser.add_argument("--adaptive", action="store_true",
                        help="Enable adaptive threshold + top-K shedding when primary links congest")
    parser.add_argument("--adaptive-threshold-mb", type=float, default=0.3)
    parser.add_argument("--congest-high", type=float, default=0.7, help="Primary link util that triggers adaptive mode")
    parser.add_argument("--topk", type=int, default=4, help="Max demotions per poll in adaptive mode")
    parser.add_argument("--enable-meter", action="store_true",
                        help="Attach an OpenFlow 1.3 DROP-band meter on the ingress leaf of demoted flows")
    parser.add_argument("--meter-kbps", type=int, default=15000)
    parser.add_argument("--duration", type=float, default=None, help="Optional run duration in seconds")
    parser.add_argument("--telemetry-csv", default=None)
    parser.add_argument("--events-json", default=None)
    parser.add_argument("--live-state", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "live", "live_state.json"),
                        help="JSON file refreshed every poll for dashboard.py")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()

    scheduler = ElephantFlowScheduler(
        onos_url=args.onos_url,
        threshold_mb=args.threshold_mb,
        poll_interval=args.poll_interval,
        enable_meter=args.enable_meter,
        meter_kbps=args.meter_kbps,
        telemetry_csv=args.telemetry_csv,
        events_json=args.events_json,
        quiet=args.quiet,
        adaptive=args.adaptive,
        adaptive_threshold_mb=args.adaptive_threshold_mb,
        congest_high=args.congest_high,
        topk=args.topk,
        live_state=args.live_state,
    )
    scheduler.run(duration=args.duration)


if __name__ == "__main__":
    main()
