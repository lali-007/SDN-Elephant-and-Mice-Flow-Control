#!/usr/bin/env python3
"""
Zero-dependency SVG charts + HTML report for the extended (v2) experiment suite.
Reads results_v2/ (produced by run_experiments.py) and writes:
  chart_v2_1_two_elephants.svg     baseline vs SDN, 2 elephants (mice RTT vs time)
  chart_v2_2_six_elephants.svg     baseline vs SDN, 6 elephants
  chart_v2_3_swarm.svg             boundary case: fixed threshold vs adaptive threshold
  chart_v2_4_percentiles.svg       steady-state mean / P95 / P99 for every scenario
  chart_v2_5_link_util.svg         primary vs bulk max link utilisation (6 elephants)
  chart_v2_6_threshold_sweep.svg   detection delay / false positives / mice P95 vs threshold
  chart_v2_7_elephant_goodput.svg  cost of protection: elephant goodput per scenario
  chart_v2_8_link_failure.svg      link failure & controller reroute timeline
  report_v2.html                   everything + summary table
"""
import argparse
import csv
import html
import json
import os
import statistics

COLORS = {
    "baseline": "#DC2626",       # Red
    "success_case": "#059669",   # Emerald Green
    "boundary_case": "#D97706",  # Amber / Orange
    "primary": "#2563EB",        # Royal Blue
    "secondary": "#7C3AED",      # Purple
    "sla": "#0F172A",            # Slate Dark
    "grid": "#E2E8F0",
    "text": "#1E293B",
    "muted": "#64748B",
    "bg": "#FFFFFF",
}


def load_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, "r") as f:
        return list(csv.DictReader(f))


def svg_header(w, h, title, subtitle=""):
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" '
        f'style="font-family: Inter, -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif; background:{COLORS["bg"]};">',
        f'<rect width="{w}" height="{h}" fill="{COLORS["bg"]}" rx="8"/>',
        f'<text x="64" y="34" font-size="18" font-weight="700" fill="{COLORS["text"]}">{html.escape(title)}</text>',
    ]
    if subtitle:
        parts.append(
            f'<text x="64" y="54" font-size="12" fill="{COLORS["muted"]}">{html.escape(subtitle)}</text>'
        )
    return parts


PALETTE = ["#DC2626", "#059669", "#2563EB", "#D97706", "#7C3AED", "#0891B2"]
SLA = 10.0


def _scale(v, lo, hi, a, b):
    return a if hi == lo else a + (v - lo) / (hi - lo) * (b - a)


def line_chart(series, title, subtitle, xlabel, ylabel, ymax=None, vlines=(), hline=None, w=920, h=400):
    L, R, T, B = 64, 24, 92, 56
    xs = [p[0] for s in series for p in s["pts"]] or [0, 1]
    ys = [p[1] for s in series for p in s["pts"]] or [0, 1]
    xmin, xmax = 0.0, max(xs)
    ymax = ymax or max(max(ys) * 1.1, (hline[0] * 1.5 if hline else 1))
    out = svg_header(w, h, title, subtitle)
    px = lambda x: _scale(x, xmin, xmax, L, w - R)
    py = lambda y: _scale(y, 0, ymax, h - B, T)
    for i in range(6):
        yv = ymax * i / 5
        out.append(f'<line x1="{L}" x2="{w-R}" y1="{py(yv):.1f}" y2="{py(yv):.1f}" stroke="{COLORS["grid"]}"/>')
        out.append(f'<text x="{L-8}" y="{py(yv)+4:.1f}" font-size="11" text-anchor="end" fill="{COLORS["muted"]}">{yv:.0f}</text>')
    for i in range(0, int(xmax) + 1, max(1, int(xmax // 8) or 1)):
        out.append(f'<text x="{px(i):.1f}" y="{h-B+16}" font-size="11" text-anchor="middle" fill="{COLORS["muted"]}">{i}</text>')
    out.append(f'<text x="{(L+w-R)/2}" y="{h-12}" font-size="12" text-anchor="middle" fill="{COLORS["text"]}">{html.escape(xlabel)}</text>')
    out.append(f'<text transform="translate(16,{(T+h-B)/2}) rotate(-90)" font-size="12" text-anchor="middle" fill="{COLORS["text"]}">{html.escape(ylabel)}</text>')
    if hline:
        out.append(f'<line x1="{L}" x2="{w-R}" y1="{py(hline[0]):.1f}" y2="{py(hline[0]):.1f}" stroke="{COLORS["sla"]}" stroke-dasharray="6 4"/>')
        out.append(f'<text x="{w-R-4}" y="{py(hline[0])-5:.1f}" font-size="11" text-anchor="end" fill="{COLORS["sla"]}">{html.escape(hline[1])}</text>')
    prev_x, row = None, 0
    for x, label, color in sorted(vlines):
        # labels of lines closer than 90 px stack downwards instead of printing on top of each other
        row = row + 1 if prev_x is not None and px(x) - prev_x < 90 else 0
        prev_x = px(x)
        out.append(f'<line x1="{px(x):.1f}" x2="{px(x):.1f}" y1="{T}" y2="{h-B}" stroke="{color}" stroke-dasharray="3 3"/>')
        out.append(f'<text x="{px(x)+4:.1f}" y="{T+12+14*row}" font-size="10" fill="{color}">{html.escape(label)}</text>')
    for s in series:
        pts = " ".join(f"{px(x):.1f},{py(min(y, ymax)):.1f}" for x, y in s["pts"])
        out.append(f'<polyline points="{pts}" fill="none" stroke="{s["color"]}" stroke-width="1.8" stroke-linejoin="round"/>')
    lx = L + 8
    for s in series:
        out.append(f'<rect x="{lx}" y="{T-14}" width="14" height="4" fill="{s["color"]}"/>')
        out.append(f'<text x="{lx+20}" y="{T-8}" font-size="11" fill="{COLORS["text"]}">{html.escape(s["name"])}</text>')
        lx += 30 + 7 * len(s["name"])
    out.append("</svg>")
    return "\n".join(out)


def bar_chart(cats, series, title, subtitle, ylabel, hline=None, w=920, h=400, ymax=None):
    L, R, T, B = 64, 24, 92, 90
    ymax = ymax or max([v for s in series for v in s["vals"]] + [hline[0] * 1.5 if hline else 1]) * 1.1
    out = svg_header(w, h, title, subtitle)
    py = lambda y: _scale(min(y, ymax), 0, ymax, h - B, T)
    for i in range(6):
        yv = ymax * i / 5
        out.append(f'<line x1="{L}" x2="{w-R}" y1="{py(yv):.1f}" y2="{py(yv):.1f}" stroke="{COLORS["grid"]}"/>')
        out.append(f'<text x="{L-8}" y="{py(yv)+4:.1f}" font-size="11" text-anchor="end" fill="{COLORS["muted"]}">{yv:.3g}</text>')
    gw = (w - L - R) / max(1, len(cats))
    bw = gw * 0.8 / max(1, len(series))
    for ci, c in enumerate(cats):
        gx = L + ci * gw + gw * 0.1
        for si, s in enumerate(series):
            v = s["vals"][ci]
            out.append(f'<rect x="{gx+si*bw:.1f}" y="{py(v):.1f}" width="{bw-2:.1f}" height="{h-B-py(v):.1f}" fill="{s["color"]}" rx="2"/>')
            out.append(f'<text x="{gx+si*bw+bw/2-1:.1f}" y="{py(v)-3:.1f}" font-size="9" text-anchor="middle" fill="{COLORS["text"]}">{v:.3g}</text>')
        out.append(f'<text x="{gx+gw*0.4:.1f}" y="{h-B+14}" font-size="10" text-anchor="end" fill="{COLORS["text"]}" '
                   f'transform="rotate(-30 {gx+gw*0.4:.1f} {h-B+14})">{html.escape(c)}</text>')
    if hline:
        out.append(f'<line x1="{L}" x2="{w-R}" y1="{py(hline[0]):.1f}" y2="{py(hline[0]):.1f}" stroke="{COLORS["sla"]}" stroke-dasharray="6 4"/>')
        out.append(f'<text x="{w-R-4}" y="{py(hline[0])-5:.1f}" font-size="11" text-anchor="end" fill="{COLORS["sla"]}">{html.escape(hline[1])}</text>')
    out.append(f'<text transform="translate(16,{(T+h-B)/2}) rotate(-90)" font-size="12" text-anchor="middle" fill="{COLORS["text"]}">{html.escape(ylabel)}</text>')
    lx = L + 8
    for s in series:
        out.append(f'<rect x="{lx}" y="{T-18}" width="12" height="10" fill="{s["color"]}"/>')
        out.append(f'<text x="{lx+16}" y="{T-9}" font-size="11" fill="{COLORS["text"]}">{html.escape(s["name"])}</text>')
        lx += 28 + 7 * len(s["name"])
    out.append("</svg>")
    return "\n".join(out)


# ------------------------------------------------------------------------------------------------
def mice_series(rd, name, color, label, bucket=0.5):
    rows = load_csv(os.path.join(rd, name, "mice_latency.csv"))
    b = {}
    for r in rows:
        k = round(float(r["elapsed_s"]) / bucket) * bucket
        b.setdefault(k, []).append(float(r["rtt_ms"]))
    return {"name": label, "color": color, "pts": sorted((k, statistics.mean(v)) for k, v in b.items())}


def bulk_start(rd, name):
    try:
        return json.load(open(os.path.join(rd, name, "metrics.json")))["bulk_start_s"]
    except Exception:
        return 4.0


def pair_chart(rd, a, b, title, subtitle, la, lb):
    if not (os.path.exists(os.path.join(rd, a)) and os.path.exists(os.path.join(rd, b))):
        return None
    return line_chart(
        [mice_series(rd, a, PALETTE[0], la), mice_series(rd, b, PALETTE[1], lb)],
        title, subtitle, "time since probes started (s)", "mice RTT, mean of 3 probes (ms)",
        vlines=[(bulk_start(rd, b), "bulk traffic starts", COLORS["muted"])], hline=(SLA, "10 ms SLA"),
        ymax=160)


def metrics_all(rd):
    p = os.path.join(rd, "all_metrics.json")
    if os.path.exists(p):
        return json.load(open(p))
    out = {}
    for n in sorted(os.listdir(rd)) if os.path.isdir(rd) else []:
        mp = os.path.join(rd, n, "metrics.json")
        if os.path.exists(mp):
            out[n] = json.load(open(mp))
    return out


def percentiles_chart(M):
    names = [n for n in M]
    def st(n):
        return M[n]["mice"].get("steady") or M[n]["mice"].get("loaded") or {}
    series = [
        {"name": "mean", "color": PALETTE[2], "vals": [st(n).get("mean_ms", 0) for n in names]},
        {"name": "P95", "color": PALETTE[3], "vals": [st(n).get("p95_ms", 0) for n in names]},
        {"name": "P99", "color": PALETTE[0], "vals": [st(n).get("p99_ms", 0) for n in names]},
    ]
    return bar_chart(names, series, "Mice RTT during bulk transfer (steady state), all scenarios",
                     "ICMP probes on the same racks as the elephants; dashed line = 10 ms SLA", "RTT (ms)",
                     hline=(SLA, "10 ms SLA"), ymax=160)


def util_chart(rd, name):
    rows = load_csv(os.path.join(rd, name, "telemetry.csv"))
    if not rows or "primary_max_link_util" not in rows[0]:
        return None
    return line_chart(
        [{"name": "express plane, busiest link", "color": PALETTE[2],
          "pts": [(float(r["elapsed_s"]), 100 * float(r["primary_max_link_util"])) for r in rows]},
         {"name": "bulk plane, busiest link", "color": PALETTE[4],
          "pts": [(float(r["elapsed_s"]), 100 * float(r["bulk_max_link_util"])) for r in rows]}],
        f"Link utilisation, {name}", "From ONOS port statistics (1 s resolution)", "controller time (s)",
        "utilisation (% of link capacity)", ymax=110)


def sweep_chart(M):
    names = [n for n in M if n.startswith("thr_")]
    if not names:
        return None
    names.sort(key=lambda n: float(n[4:]))
    cats = [n[4:] + " MB" for n in names]
    d = [M[n]["control"].get("detect_delay_mean_s") or 0 for n in names]
    fp = [M[n]["control"].get("false_positive_demotions", 0) for n in names]
    p95 = [(M[n]["mice"].get("initial_0_8s") or {}).get("p95_ms", 0) for n in names]
    w = 920
    parts = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 920 1080" width="920" style="font-family:Inter,sans-serif;background:#fff">']
    y = 0
    for t, sub, vals, col, unit in (
        ("Elephant detection delay vs threshold", "later detection = longer mice exposure", d, PALETTE[3], "seconds after transfer start"),
        ("False-positive demotions vs threshold", "1.2 MB medium flows wrongly treated as elephants", fp, PALETTE[0], "flows demoted"),
        ("Mice P95 RTT in the first 8 s after bulk start", "detection-delay window", p95, PALETTE[2], "RTT (ms)"),
    ):
        inner = bar_chart(cats, [{"name": t, "color": col, "vals": vals}], t, sub, unit, w=920, h=360,
                          hline=(SLA, "10 ms SLA") if unit == "RTT (ms)" else None)
        inner = inner.replace('<svg ', f'<svg y="{y}" ', 1)
        parts.append(inner)
        y += 360
    parts.append("</svg>")
    return "\n".join(parts)


def goodput_chart(M):
    names = [n for n in M if M[n]["bulk"].get("elephant")]
    if not names:
        return None
    return bar_chart(names, [{"name": "mean elephant goodput (Mbps)", "color": PALETTE[2],
                              "vals": [M[n]["bulk"]["elephant"]["mean_goodput_mbps"] for n in names]},
                             {"name": "mean FCT (s)", "color": PALETTE[3],
                              "vals": [M[n]["bulk"]["elephant"]["mean_fct_s"] for n in names]}],
                     "Cost of protection: elephant goodput and flow completion time",
                     "Elephants are moved to the longer, slower bulk plane; they trade latency for mice protection",
                     "Mbps / seconds")


def failure_chart(rd):
    n = "link_failure"
    p = os.path.join(rd, n)
    if not os.path.exists(p):
        return None
    m = json.load(open(os.path.join(p, "metrics.json")))
    ev = json.load(open(os.path.join(p, "events.json"))) if os.path.exists(os.path.join(p, "events.json")) else {}
    base = ev.get("start_epoch")
    series = [mice_series(rd, n, PALETTE[2], "mice RTT (ms)")]
    rows = load_csv(os.path.join(p, "telemetry.csv"))
    # align controller time with probe time via bulk start
    vl = []
    pr_start = None
    csvr = load_csv(os.path.join(p, "mice_latency.csv"))
    if csvr and base:
        pr_start = float(csvr[0]["t_epoch"]) - float(csvr[0]["elapsed_s"])
        shift = base - pr_start
        series.append({"name": "bulk-plane busiest link (%)", "color": PALETTE[4],
                       "pts": [(float(r["elapsed_s"]) + shift, 100 * float(r["bulk_max_link_util"]) / 5) for r in rows
                               if float(r["elapsed_s"]) + shift >= 0]})
        fi = m.get("link_failure", {})
        if "fail_epoch" in fi:
            vl.append((fi["fail_epoch"] - pr_start, "link down", PALETTE[0]))
        if "restore_epoch" in fi:
            vl.append((fi["restore_epoch"] - pr_start, "link up", PALETTE[1]))
        for c in ev.get("control_events", []):
            if c["kind"] in ("reroute", "fallback"):
                delay = c["epoch"] - fi["fail_epoch"] if "fail_epoch" in fi else None
                vl.append((c["epoch"] - pr_start, c["kind"] + (f" (+{delay:.2f} s)" if delay is not None else ""), PALETTE[3]))
                break
    return line_chart(series, "Link failure: PB1-PB2 bulk trunk down mid-transfer",
                      "Mice stay on the express plane; demoted elephant is rerouted by the controller "
                      "(bulk-link utilisation divided by 5 to share the axis)", "time since probes started (s)", "RTT (ms) / scaled util",
                      vlines=vl, hline=(SLA, "10 ms SLA"), ymax=40)


def table_html(M):
    head = ["Scenario", "Category", "Mice mean (ms)", "P95", "P99", "Max", "&lt;10 ms %", "SLA-violation (s)",
            "Elephant Mbps", "Demotions", "Detect delay (s)", "Reroutes", "Loss %"]
    rows = []
    for n, r in M.items():
        m = r["mice"].get("steady") or r["mice"].get("loaded") or {}
        e = r["bulk"].get("elephant") or r["bulk"].get("swarm") or {}
        c = r["control"]
        cells = [n, r["category"], m.get("mean_ms"), m.get("p95_ms"), m.get("p99_ms"), m.get("max_ms"),
                 m.get("pct_under_10ms"), r["mice"]["sla_violation_s"], e.get("mean_goodput_mbps"),
                 c["demotions"], c["detect_delay_mean_s"], c["reroutes"], r["loss_pct"]]
        rows.append("<tr>" + "".join(f"<td>{'' if v is None else v}</td>" for v in cells) + "</tr>")
    return ("<table><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>" + "".join(rows) + "</table>")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results-dir", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "results_v2"))
    rd = ap.parse_args().results_dir
    M = metrics_all(rd)
    if not M:
        print(f"no metrics found in {rd}")
        return
    charts = {
        "chart_v2_1_two_elephants.svg": pair_chart(rd, "baseline_2eleph", "sdn_2eleph",
            "Success case: 2 elephants", "Without vs with the proactive scheduler", "no scheduler", "SDN scheduler"),
        "chart_v2_2_six_elephants.svg": pair_chart(rd, "baseline_6eleph", "sdn_6eleph",
            "Success case at scale: 6 elephants across 2 pods", "Least-loaded bulk-path selection", "no scheduler", "SDN scheduler"),
        "chart_v2_3_swarm.svg": pair_chart(rd, "swarm_fixed", "swarm_adaptive",
            "Boundary case: 30 sub-threshold flows", "Fixed 2 MB threshold fails; adaptive threshold + top-K shedding recovers",
            "fixed threshold (fails)", "adaptive threshold"),
        "chart_v2_4_percentiles.svg": percentiles_chart(M),
        "chart_v2_5_link_util.svg": util_chart(rd, "sdn_6eleph"),
        "chart_v2_6_threshold_sweep.svg": sweep_chart(M),
        "chart_v2_7_elephant_goodput.svg": goodput_chart(M),
        "chart_v2_8_link_failure.svg": failure_chart(rd),
    }
    body = []
    for fn, svg in charts.items():
        if svg:
            with open(os.path.join(rd, fn), "w") as f:
                f.write(svg)
            body.append(f'<div class="card">{svg}</div>')
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Task 2 v2 results</title>
<style>body{{font-family:Inter,Segoe UI,sans-serif;margin:24px;background:#F8FAFC;color:#1E293B}}
.card{{background:#fff;border:1px solid #E2E8F0;border-radius:8px;margin:16px 0;padding:8px;overflow-x:auto}}
table{{border-collapse:collapse;font-size:12px;background:#fff}}td,th{{border:1px solid #E2E8F0;padding:4px 8px;text-align:right}}
th{{background:#F1F5F9}}td:first-child,th:first-child{{text-align:left}}</style></head><body>
<h1>Task 2: Elephant vs. Mice scheduling, 13-switch / 14-host fabric</h1>
<div class="card">{table_html(M)}</div>{''.join(body)}</body></html>"""
    with open(os.path.join(rd, "report_v2.html"), "w") as f:
        f.write(doc)
    print(f"wrote {sum(1 for s in charts.values() if s)} charts + report_v2.html to {rd}")


if __name__ == "__main__":
    main()
