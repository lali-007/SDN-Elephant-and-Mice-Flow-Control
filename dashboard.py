#!/usr/bin/env python3
"""
Live SDN dashboard (standard library only - no Flask, no pip installs).   python3 dashboard.py -> http://localhost:8080

Reads only files, so it never talks to Mininet or ONOS directly:
    live/live_state.json        controller state (written by flow_scheduler.py every poll)
    live/rtt_*.csv              mice ping probes (started by dc_fabric.py; results_v2/<scenario>/ during experiments)
    live/pdu_*                  user transfers: the dashboard drops requests in pdu_queue/, pdu.py (inside Mininet)
                                runs them and writes pdu_progress/ + pdu_results/
    results_v2/all_metrics.json measured results for the test-case table
"""
import argparse
import csv
import glob
import json
import os
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from topo_meta import topology_meta

HERE = os.path.dirname(os.path.abspath(__file__))
LIVE_STATE = os.path.join(HERE, "live", "live_state.json")
RTT_GLOBS = [os.path.join(HERE, "live", "rtt_*.csv"), os.path.join(HERE, "results_v2", "*", "rtt_*.csv")]
RTT_WINDOW_S = 90
QUEUE_DIR = os.path.join(HERE, "live", "pdu_queue")
RESULT_DIR = os.path.join(HERE, "live", "pdu_results")
WORKER_HB = os.path.join(HERE, "live", "pdu_worker.json")
PROGRESS_DIR = os.path.join(HERE, "live", "pdu_progress")


def scenario_catalogue():
    """The 14 test cases (from run_experiments.py) joined with measured results, if any."""
    try:
        from run_experiments import build_scenarios
        sc = build_scenarios(30.0, 15, 1.5)
    except Exception:
        sc = {}
    res = read_json(os.path.join(HERE, "results_v2", "all_metrics.json")) or {}
    out = []
    for name, v in sc.items():
        r = res.get(name)
        row = {"name": name, "category": v["category"], "desc": v["desc"], "run": bool(r)}
        if r:
            st = r.get("mice", {}).get("steady", {}) or {}
            row.update(p95=st.get("p95_ms"), mean=st.get("mean_ms"), pct=st.get("pct_under_10ms"),
                       viol=r.get("mice", {}).get("sla_violation_s"), dem=r.get("control", {}).get("demotions"))
        out.append(row)
    return out


def pdu_status():
    hb = read_json(WORKER_HB) or {}
    results = []
    if os.path.isdir(RESULT_DIR):
        for fn in sorted(os.listdir(RESULT_DIR))[-12:]:
            r = read_json(os.path.join(RESULT_DIR, fn))
            if r:
                results.append(r)
    running = []
    if os.path.isdir(PROGRESS_DIR):
        for fn in os.listdir(PROGRESS_DIR):
            fp = os.path.join(PROGRESS_DIR, fn)
            r = read_json(fp)
            try:
                fresh = time.time() - os.path.getmtime(fp) < 10
            except OSError:
                fresh = False
            if r and r.get("status") in ("starting", "running") and fresh:
                running.append({"id": r["id"], "spec": r.get("spec", {})})
    pending = len(os.listdir(QUEUE_DIR)) if os.path.isdir(QUEUE_DIR) else 0
    return {"mininet": time.time() - hb.get("epoch", 0) < 5, "hosts": hb.get("hosts", []),
            "pending": pending, "running": running, "results": results[::-1]}


def read_json(path):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return None


def read_rtt_csv(path):
    pts = []
    try:
        with open(path) as f:
            for r in csv.DictReader(f):
                pts.append((float(r["t_epoch"]), float(r["rtt_ms"])))
    except Exception:
        pass
    return pts


class LiveSource:
    def snapshot(self):
        state = read_json(LIVE_STATE)
        now = time.time()
        rtt = {}
        for g in RTT_GLOBS:
            for p in glob.glob(g):
                try:
                    if now - os.path.getmtime(p) > 20:
                        continue
                except OSError:
                    continue
                name = os.path.basename(p)[4:-4].replace("_", "→")
                rtt[name] = [pt for pt in read_rtt_csv(p) if pt[0] >= now - RTT_WINDOW_S]
        fresh = bool(state) and now - state.get("epoch", 0) < 10
        if state and not fresh:
            # Controller is not running: never present its last snapshot as live traffic.
            state = dict(state, mode="OFF", flows=[], demoted_active=0, active_flows=0, primary_max_util=0.0,
                         bulk_max_util=0.0, boundary_alert=False,
                         links=[dict(l, util=0.0, mbps=0.0) for l in state.get("links", [])],
                         stale_s=round(now - state.get("epoch", 0)))
        return {"mode": "live", "fresh": fresh, "now": now, "state": state, "rtt": rtt}


def make_handler(source):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, body, ctype="application/json"):
            data = body if isinstance(body, bytes) else body.encode()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path.startswith("/api/state"):
                self._send(json.dumps(source.snapshot()))
            elif self.path.startswith("/api/meta/"):
                try:
                    self._send(json.dumps(topology_meta(self.path.rsplit("/", 1)[1])))
                except ValueError:
                    self.send_error(404)
            elif self.path.startswith("/api/scenarios"):
                self._send(json.dumps(scenario_catalogue()))
            elif self.path.startswith("/api/pdu/"):
                pid = self.path.rsplit("/", 1)[1]
                if not pid.isalnum():
                    return self.send_error(400)
                self._send(json.dumps(read_json(os.path.join(HERE, "live", "pdu_progress", pid + ".json")) or {"status": "unknown"}))
            elif self.path.startswith("/api/pdu"):
                self._send(json.dumps(pdu_status()))
            elif self.path in ("/", "/index.html"):
                with open(os.path.join(HERE, "dashboard.html"), "rb") as f:
                    self._send(f.read(), "text/html; charset=utf-8")
            else:
                self.send_error(404)

        def do_POST(self):
            if not self.path.startswith("/api/pdu"):
                return self.send_error(404)
            try:
                spec = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                if self.path.startswith("/api/pdu/abort"):
                    target = str(spec.get("id", ""))
                    if not target.isalnum():
                        raise ValueError("bad id")
                    os.makedirs(QUEUE_DIR, exist_ok=True)
                    with open(os.path.join(QUEUE_DIR, f"{int(time.time() * 1000)}_abort.json"), "w") as f:
                        json.dump({"abort": target}, f)
                    return self._send(json.dumps({"aborting": target}))
                for k in ("src", "dst"):
                    if not isinstance(spec.get(k), str) or not spec[k].isalnum():
                        raise ValueError("bad host")
                spec = {k: (str(spec[k]) if k in spec else "") for k in
                        ("src", "dst", "proto", "size", "count", "duration", "flows", "ping")}
                spec["id"] = uuid.uuid4().hex[:8]
                spec["submitted"] = time.time()
                os.makedirs(QUEUE_DIR, exist_ok=True)
                with open(os.path.join(QUEUE_DIR, f"{int(spec['submitted'] * 1000)}_{spec['id']}.json"), "w") as f:
                    json.dump(spec, f)
                self._send(json.dumps({"queued": spec["id"]}))
            except Exception as exc:
                self.send_error(400, str(exc))

    return H


def main():
    ap = argparse.ArgumentParser(description="Live SDN elephant/mice dashboard")
    ap.add_argument("--port", type=int, default=8080)
    a = ap.parse_args()
    source = LiveSource()
    srv = ThreadingHTTPServer(("0.0.0.0", a.port), make_handler(source))
    print(f"Dashboard -> http://localhost:{a.port}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
