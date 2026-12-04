#!/usr/bin/env python3
"""Mice latency probe: wraps `ping -i <interval>` and appends every reply to a CSV (t_epoch,seq,rtt_ms).
The CSV is tailed live by dashboard.py and parsed by run_experiments.py.

Usage (inside a Mininet host):  h1 python3 rtt_probe.py --dst 10.0.0.5 --out live/rtt_h1_h5.csv --count 1000
Prints a final 'SUMMARY tx rx' line (used for loss)."""
import argparse, re, subprocess, time

RE = re.compile(r"icmp_seq=(\d+)\s+ttl=\d+\s+time=([0-9.]+)\s*ms")
SUM = re.compile(r"(\d+)\s+packets transmitted,\s+(\d+)\s+received")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dst", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--count", type=int, default=150)
    ap.add_argument("--interval", type=float, default=0.2)
    a = ap.parse_args()
    tx = rx = 0
    with open(a.out, "w", buffering=1) as f:
        f.write("t_epoch,seq,rtt_ms\n")
        p = subprocess.Popen(["ping", "-i", str(a.interval), "-c", str(a.count), a.dst],
                             stdout=subprocess.PIPE, text=True, bufsize=1)
        for line in p.stdout:
            m = RE.search(line)
            if m:
                f.write(f"{time.time():.3f},{m.group(1)},{m.group(2)}\n")
                rx += 1
            m = SUM.search(line)
            if m:
                tx, rx = int(m.group(1)), int(m.group(2))
        p.wait()
    print(f"SUMMARY {tx or a.count} {rx}")


if __name__ == "__main__":
    main()
