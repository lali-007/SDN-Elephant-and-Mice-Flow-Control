#!/usr/bin/env python3
"""
Lightweight Zero-Dependency TCP Traffic Generator for Elephant & Medium Flows
=============================================================================
Provides exact byte-count TCP transfers with Flow Completion Time (FCT) and
goodput (Mbps) measurement across single or many parallel TCP ports.

Modes:
  - server: Multi-port TCP sink accepting arbitrary concurrent connections
            across port range [base_port, base_port + num_ports - 1].
  - client: Launches N parallel TCP flows (each transferring exact `size_mb`
            megabytes to distinct destination ports so ONOS creates distinct
            5-tuple OpenFlow entries) and outputs structured JSON metrics.
"""

import argparse
import json
import os
import socket
import threading
import time

PROGRESS = {}   # flow idx -> bytes sent so far (read by the progress reporter)
CHUNK_SIZE = 65536  # 64 KB application send/recv buffer


def _handle_sink_conn(conn):
    try:
        while True:
            data = conn.recv(CHUNK_SIZE)
            if not data:
                break
        conn.sendall(b"K")  # 1-byte ack after client EOF (used by the RPC mice client to time request/response)
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _serve_port(port):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", port))
    srv.listen(128)
    while True:
        try:
            conn, _ = srv.accept()
            t = threading.Thread(target=_handle_sink_conn, args=(conn,), daemon=True)
            t.start()
        except Exception:
            break


def run_server(base_port, num_ports):
    threads = []
    for p in range(base_port, base_port + num_ports):
        t = threading.Thread(target=_serve_port, args=(p,), daemon=True)
        t.start()
        threads.append(t)
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        pass


def _run_single_flow(host, port, total_bytes, results, idx, start_delay=0.0, duration=0.0):
    if start_delay > 0:
        time.sleep(start_delay)
    payload = b"E" * CHUNK_SIZE
    sent = 0
    t0 = time.monotonic()
    error = None
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(90.0)
    try:
        sock.connect((host, port))
        while (time.monotonic() - t0 < duration) if duration > 0 else (sent < total_bytes):
            rem = CHUNK_SIZE if duration > 0 else total_bytes - sent
            buf = payload if rem >= CHUNK_SIZE else payload[:rem]
            n = sock.send(buf)
            if n <= 0:
                break
            sent += n
            PROGRESS[idx] = sent
        sock.shutdown(socket.SHUT_WR)
    except Exception as exc:
        error = str(exc)
    finally:
        try:
            sock.close()
        except Exception:
            pass
    fct = max(time.monotonic() - t0, 1e-4)
    goodput_mbps = (sent * 8.0) / (fct * 1_000_000.0)
    results[idx] = {
        "dst_ip": host,
        "dst_port": port,
        "target_bytes": total_bytes,
        "sent_bytes": sent,
        "sent_mb": round(sent / 1_000_000.0, 3),
        "fct_s": round(fct, 3),
        "goodput_mbps": round(goodput_mbps, 2),
        "error": error,
    }


def run_client(host, base_port, num_flows, size_mb, stagger_s=0.0, out_json=None, duration=0.0, progress_file=None):
    total_bytes = int(size_mb * 1_000_000)
    results = [None] * num_flows
    threads = []
    t_wall0 = time.monotonic()
    done = threading.Event()
    if progress_file:
        def _report():
            while not done.is_set():
                try:
                    tmp = progress_file + ".tmp"
                    with open(tmp, "w") as f:
                        json.dump({"t": round(time.monotonic() - t_wall0, 3),
                                   "sent": [PROGRESS.get(i, 0) for i in range(num_flows)]}, f)
                    os.replace(tmp, progress_file)
                except Exception:
                    pass
                done.wait(0.25)
        threading.Thread(target=_report, daemon=True).start()
    for i in range(num_flows):
        port = base_port + i
        t = threading.Thread(
            target=_run_single_flow,
            args=(host, port, total_bytes, results, i, i * stagger_s, duration),
        )
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    wall_s = max(time.monotonic() - t_wall0, 1e-4)
    done.set()
    if progress_file:
        try:
            with open(progress_file, "w") as f:
                json.dump({"t": round(wall_s, 3), "sent": [PROGRESS.get(i, 0) for i in range(num_flows)], "final": True}, f)
        except Exception:
            pass

    total_sent = sum(r["sent_bytes"] for r in results if r)
    summary = {
        "dst_ip": host,
        "num_flows": num_flows,
        "size_mb_per_flow": size_mb,
        "wall_time_s": round(wall_s, 3),
        "aggregate_goodput_mbps": round((total_sent * 8.0) / (wall_s * 1_000_000.0), 2),
        "flows": results,
    }
    if out_json:
        with open(out_json, "w") as f:
            json.dump(summary, f, indent=2)
    else:
        print(json.dumps(summary, indent=2))


def run_rpc(host, port, count, size_kb, interval_s, out_json=None):
    """Short request/response 'mice' RPCs: connect, send size_kb, wait for 1-byte ack. Records RPC latency."""
    lat = []
    errors = 0
    payload = b"R" * int(size_kb * 1000)
    t_start = time.time()
    for _ in range(count):
        t0 = time.monotonic()
        try:
            s = socket.create_connection((host, port), timeout=5.0)
            s.sendall(payload)
            s.shutdown(socket.SHUT_WR)
            s.recv(1)
            s.close()
            lat.append({"t": round(time.time() - t_start, 3), "rpc_ms": round((time.monotonic() - t0) * 1000.0, 2)})
        except Exception:
            errors += 1
        rem = interval_s - (time.monotonic() - t0)
        if rem > 0:
            time.sleep(rem)
    summary = {"host": host, "port": port, "count": count, "size_kb": size_kb, "errors": errors,
               "start_epoch": t_start, "samples": lat}
    if out_json:
        with open(out_json, "w") as f:
            json.dump(summary, f)
    else:
        print(json.dumps(summary))


def main():
    parser = argparse.ArgumentParser(description="TCP Elephant / Medium Flow Generator")
    sub = parser.add_subparsers(dest="mode", required=True)

    sp = sub.add_parser("server", help="Start multi-port TCP sink")
    sp.add_argument("--base-port", type=int, default=5000)
    sp.add_argument("--num-ports", type=int, default=32)

    cp = sub.add_parser("client", help="Send exact-size TCP flow(s)")
    cp.add_argument("--host", required=True)
    cp.add_argument("--base-port", type=int, default=5000)
    cp.add_argument("--num-flows", type=int, default=1)
    cp.add_argument("--size-mb", type=float, default=50.0)
    cp.add_argument("--stagger", type=float, default=0.0, help="Stagger seconds between flow starts")
    cp.add_argument("--duration", type=float, default=0.0, help="Send for N seconds instead of a fixed size")
    cp.add_argument("--progress-file", default=None, help="write live byte counters here every 0.25 s")
    cp.add_argument("--out-json", default=None)

    rp = sub.add_parser("rpc", help="Short request/response mice RPCs with latency measurement")
    rp.add_argument("--host", required=True)
    rp.add_argument("--port", type=int, default=6000)
    rp.add_argument("--count", type=int, default=100)
    rp.add_argument("--size-kb", type=float, default=10.0)
    rp.add_argument("--interval", type=float, default=0.25)
    rp.add_argument("--out-json", default=None)

    args = parser.parse_args()
    if args.mode == "rpc":
        run_rpc(args.host, args.port, args.count, args.size_kb, args.interval, args.out_json)
        return
    if args.mode == "server":
        run_server(args.base_port, args.num_ports)
    else:
        run_client(
            args.host,
            args.base_port,
            args.num_flows,
            args.size_mb,
            stagger_s=args.stagger,
            out_json=args.out_json,
            duration=args.duration,
            progress_file=args.progress_file,
        )


if __name__ == "__main__":
    main()
