# Task 2: Proactive Elephant vs. Mice Flow Scheduling (SDN, ONOS + Mininet)

**Idea in one line:** small latency-sensitive flows ("mice": pings, RPCs) suffer when they queue behind large transfers ("elephants"). The controller watches per-flow byte counters and, once a flow passes a byte threshold, moves it to a separate bulk path, so mice keep a short queue.

## 1. Topology (13 switches, 14 hosts): `topo_meta.py`, `dc_fabric.py`
```
        E1          E2                 EXPRESS spines (mice path)       20 Mbps, 1 ms
    PB1    PB2    PB3        BC        BULK plane + bulk core (elephants) 20/30/40 Mbps, 2 ms
  L1  L2  L3  L4  L5  L6     BL        6 ToR leaves in 3 pods + border leaf
  h1-h4   h5-h8   h9-h12   h13-h14     2 servers per leaf, 2 storage servers on BL
```
- Leaf-spine (Clos) fabric, as in Al-Fares et al. SIGCOMM'08, VL2 (SIGCOMM'09), the Facebook DC fabric (2014) and Cisco ACI / Arista design guides. Every leaf is dual-homed to both express spines.
- Express path between racks = 2 hops, so ONOS shortest-path puts every new flow there. The bulk path = 3–4 hops, with several alternatives (direct PB–PB, or via PB3 / BC).
- Link speeds are scaled down (20 Mbps) so Mininet can reproduce real queueing.
- **Simplification (say it in the viva):** real fabrics usually share the same spines and separate traffic with QoS queues or ECMP/WCMP weights. Here the bulk plane is a separate set of switches so the effect is easy to see and measure.

## 2. SDN logic (what / why / how): `flow_scheduler.py`
- **What:** data-centre traffic is heavy-tailed. A few elephants carry most bytes (Benson et al., IMC'10).
- **Why ECMP is not enough:** ECMP hashes flows, not flow sizes, so mice can share a queue with an elephant (Hedera, NSDI'10).
- **How:** poll per-5-tuple counters every 0.5 s (DevoFlow SIGCOMM'11, Mahout INFOCOM'11). A flow over 2 MB is demoted: higher-priority rules for that 5-tuple are installed along the least-loaded bulk path, egress switch first, ingress last (make-before-break).
- **Extra control functions:**
  - Adaptive threshold: if an express link passes 70% utilisation, the threshold drops to 0.3 MB and the 4 heaviest flows per poll are demoted.
  - Link-failure reroute: if no bulk path is left, the flow falls back to express.
  - Finished flows are released.
  - Optional OpenFlow 1.3 meter.

## 3. Test cases and measured results (`run_experiments.py` -> `results_v2/`)
Mice = 4 ping probes (one ping every 0.2 s each). SLA = RTT under 10 ms. Two windows are reported:
- **Whole transfer**: every probe while bulk traffic runs, including the first seconds before the controller detects an elephant.
- **Steady P95**: from 8 s after bulk traffic starts, i.e. after detection. For the swarm scenarios this window is only about 1 s (20 samples), so their steady P95 is not used as evidence.

| Scenario | Type | % of pings < 10 ms (whole transfer) | Time above 10 ms (s) | Steady P95 (ms) | Demotions | What it shows |
|---|---|---|---|---|---|---|
| baseline_2eleph | success | 50.8 | 6.0 | 95.77 | 0 | Problem: no scheduler, mice queue behind 2 elephants |
| sdn_2eleph | success | **91.5** | **1.0** | **4.29** | 2 | Scheduler fixes it; elephant goodput unchanged (20.53 vs 19.80 Mbps) |
| baseline_6eleph | success | 29.6 | 10.1 | 95.97 | 0 | Worse with 6 elephants |
| sdn_6eleph | success | **93.8** | **1.4** | **4.30** | 6 | Fixed; elephants spread over several bulk paths |
| sdn_mixed | success | 85.0 | 1.9 | 4.17 | 3 | Elephants + medium flows + RPC mice; RPC latency unchanged under load (17.0 -> 16.2 ms) |
| swarm_fixed | boundary (**fails**) | 52.5 | 4.4 | (1 s window) | 0 | 30 flows of 1.5 MB stay under 2 MB: nothing is demoted |
| swarm_adaptive | boundary | 55.9 | 3.4 | (1 s window) | 30 | Adaptive threshold demotes the swarm: swarm FCT 2.81 -> 1.66 s (-41 %), violation time -23 %. Mice still suffer for the first ~3 s |
| bulk_overload | boundary | 92.7 | 1.8 | 4.30 | 8 | Mice safe; elephants slowed (15.4 Mbps, FCT 17.1 s) |
| link_failure | boundary | 91.4 | 1.1 | 4.20 | 3 | PB1–PB2 cut: flow rerouted via BC in 0.06 s, no fallback needed |
| thr_0.5 / 1 / 2 / 5 / 10 | sweep | 82.2 / 82.8 / 80.2 / 77.4 / 69.5 | 2.1 / 2.0 / 2.3 / 2.7 / 3.7 | 4.1–4.3 | 16 / 14 / 2 / 2 / 2 | Below 2 MB: 12 false positives (1.2 MB medium flows demoted). Above 2 MB: detection slows (2.56 s at 5 MB, 4.57 s at 10 MB) and mice violation time grows. 2 MB is the balance |

## 3b. Reproducing the papers' results
Each row: what the paper reports (from the PDFs in `research_papers/`), what we measured, and whether we reproduce it.

| Paper | Published finding | Our measurement | Reproduced? |
|---|---|---|---|
| **PIAS** (Bai et al., NSDI 2015) | Demoting flows by bytes sent, with no flow-size knowledge, cuts short-flow average FCT by about 37–47 % (web search) and up to 50 % vs DCTCP, and "does not severely penalize the large flows". | Time mice spend above 10 ms: 6.0 -> 1.0 s (-83 %, 2 elephants), 10.1 -> 1.4 s (-86 %, 6 elephants). Pings under 10 ms: 50.8 % -> 91.5 %. Steady P95 95.77 -> 4.29 ms. Elephant goodput 19.80 -> 20.53 Mbps (no penalty). | **Yes.** Our gain is larger because we move elephants to a separate path rather than a lower-priority queue on the same link. |
| **AWAFS** (Gutiérrez et al., 2022) and PIAS's "threshold mismatch" | A static threshold that doesn't match the workload hurts short flows. AWAFS adapts the threshold: -9.6 % avg / -16.6 % tail short-flow FCT and -36 % overall FCT vs PIAS. | Fixed 2 MB vs 30 × 1.5 MB swarm: 0 demotions. Adaptive (0.3 MB when express > 70 %): 30 demotions, swarm FCT 2.81 -> 1.66 s (-41 %), mice time above 10 ms 4.4 -> 3.4 s (-23 %). | **Partly.** Same direction and similar size for FCT. Mice still violate for the first ~3 s while adaptive mode reacts. |
| **Hamdan et al.** (IEEE Access 2020) | Pre-set thresholds cannot scale with changes in traffic. | Threshold sweep: no single value is best. 0.5–1 MB gives 12 false positives; 10 MB delays detection to 4.57 s and mice drop to 69.5 % under 10 ms. | **Yes.** |
| **DevoFlow** (Curtis et al., SIGCOMM 2011) | Let switches handle mice; the controller acts only on significant flows: 10–53× fewer flow-table entries, 10–42× fewer control messages, up to 32 % more throughput than ECMP on a Clos. | sdn_mixed: 232 flows tracked, controller acted on 3 (1.3 %), adding 12 rules. | **Partly.** The controller workload part is reproduced. The table-size saving is not: ONOS's reactive forwarding still installs one rule per flow for every flow. |
| **Tan & Chong** (CMC 2022) | The controller manages only elephants, via the REST API; controller workload drops to 48 %; microflows respond 85 ms faster. | Same architecture: REST polling of ONOS, elephant rules installed in 5–6 ms each; mice stay on default forwarding. | **Architecture yes**; their numbers come from a different setup and are not directly comparable. |
| **Madanapalli et al.** (NOMS 2018) | Elephants are 5–10 % of flows but 60–80 % of bytes; commodity OpenFlow counters are enough to detect them. | sdn_mixed: 3 elephants out of 232 tracked flows carry about 94 % of the bytes; OVS counters read through ONOS were sufficient. | **Yes.** |
| **Mahout** (Curtis et al., INFOCOM 2011) | Switch-counter polling detects elephants at least 10× later than end-host detection. | Detection takes 1.05–4.57 s (2.06 s at 2 MB). Sending 2 MB at 20 Mbps takes only 0.8 s, so about 1.2 s is polling lag (ONOS 1 s stats + 0.5 s controller poll). That lag is the early mice spike in every SDN run. | **Yes** (as a limitation we measured). |
| **Nesterenko & Marinov** (2025) | Classify flows as mice, medium and elephant, and adapt control to load. | Flows are shown as mouse / medium / elephant; the threshold adapts to express-link load. | Design only (the paper gives no numbers to compare). |

**Limits:**
- Detection is reactive: a flow must first send threshold bytes and wait for the next ONOS stats poll, so the first ~2 s are unprotected (mice P95 in the first 8 s is 77–95 ms in every SDN run).
- No DSCP / priority queues; protection comes only from path separation.
- Intra-pod pairs tie in hop count, so the scenarios use inter-pod pairs.

## 4. How to run
ONOS 2.7 runs in Docker (`onos-controller`, REST :8181, OpenFlow :6653) with the apps `org.onosproject.openflow` and `org.onosproject.fwd`. If ONOS stops answering (Java out of memory), run `docker restart onos-controller`.

```bash
cd ~/Downloads/Project/"Task 2"
python3 selftest_scheduler.py               # offline logic test (no sudo)
sudo mn -c
sudo python3 run_experiments.py             # all 14 scenarios, ~10 min -> results_v2/
```

**Live demo:** three terminals. Only one Mininet session can run at a time; a second one refuses to start.
```bash
sudo mn -c && sudo python3 dc_fabric.py --pingall   # 1. network + 4 mice probes (auto)
python3 flow_scheduler.py --adaptive                # 2. controller
python3 dashboard.py                                # 3. http://localhost:8080
```

**Using the dashboard:**
- Click a host to choose the sender (green), then another for the receiver (orange).
- Choose a size (KB/MB/GB) or a duration, TCP or ICMP, and the number of parallel flows. Then press **Send**.
- While it runs you see live progress, speed, ETA, the throughput chart, and whether the controller classified the flow as an elephant and which path it took.
- **Abort** stops the transfer you are watching; **Abort ALL** stops every transfer.
- A yellow banner means the controller is not running.

The same is available in the Mininet CLI: `pdu h2 h6 tcp 50MB`, `pdu h1 h5 icmp 1400 count=20`, `pdu h2 h6 tcp duration=30 ping=h3:h9` (`pduhelp`).

## 5. Files
| File | Role |
|---|---|
| `topo_meta.py` | Topology definition (switches, hosts, link speeds, dashboard layout), shared by all tools |
| `dc_fabric.py` | Builds the Mininet network, starts probes, Mininet CLI with `pdu` |
| `flow_scheduler.py` | The SDN controller app (ONOS REST) |
| `run_experiments.py` | Runs the 14 scenarios and writes metrics |
| `traffic_gen.py`, `rtt_probe.py` | TCP elephant/medium/RPC traffic, ping probe |
| `pdu.py` | User transfers (CLI and dashboard), abort |
| `dashboard.py` / `.html` | Live web dashboard |
| `generate_charts.py` | Charts and `report_v2.html` from `results_v2/` |
| `selftest_scheduler.py` | Offline test of the controller logic against a fake ONOS (15 checks) |
| `results_v2/` | Measured results: per scenario `metrics.json`, `mice_latency.csv`, `telemetry.csv`, `events.json` |
