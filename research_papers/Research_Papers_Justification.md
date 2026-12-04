# Research Paper Justification & Mapping Guide
**Project:** Proactive Elephant vs. Mice Flow Scheduling in Software-Defined Data Center Networks  
**Stack:** Mininet (13 OVS Switches, 14 Hosts) · ONOS Controller · `flow_scheduler.py` (REST/OpenFlow) · Live Dashboard  

---

## 1. Project Architecture Summary (Reference Baseline)

This document explains how each filtered research paper from the NotebookLM collection (*"Software-Defined Network Flow Management and Traffic Control"*) directly supports the design, implementation, boundary-case mitigation, and evaluation of our SDN project:

- **Topology (`topo_meta.py`, `dc_fabric.py`):** Multi-path spine-leaf fabric with low-latency **Express** links (20 Mbps, 1 ms) and longer-hop **Bulk** links (20–40 Mbps, 2 ms). Because bulk paths have more hops by design, ONOS's default shortest-path forwarding automatically places every newly arriving flow onto the express path.
- **Proactive Detection & Isolation (`flow_scheduler.py`):** Every `0.5 s`, the controller app polls ONOS for per-TCP-flow byte counters and switch port counters. Once a flow exceeds **2 MB**, it is classified as an **elephant flow** and demoted to the least-loaded bulk path using higher-priority OpenFlow rules.
- **Drop-Free Path Updates:** Rules are installed in reverse hop order (**last switch first, first switch last**) so packets are never dropped mid-transition.
- **Adaptive Swarm Mitigation (Boundary Case):** To solve the boundary case where dozens of parallel medium-sized flows stay just below the 2 MB threshold and collectively congest the express link, **Adaptive Mode** monitors express link utilization. If an express link exceeds **70% load**, the threshold dynamically drops to **0.3 MB** and the 4 largest flows are migrated per poll.
- **Resilience & Evaluation (`run_experiments.py`, `selftest_scheduler.py`):** Handles link failures via bulk rerouting (or fallback to express) and cleans up rules for finished flows. Evaluated across 14 scenarios measuring **mice P95 latency (<10 ms SLA)**, **SLA compliance %**, **goodput**, **flow completion time (FCT)**, **demotion counts**, and **detection delay**.

---

## 2. Core Research Papers (8 Must-Cite Papers)

### 1. DevoFlow: Scaling Flow Management for High-Performance Networks
- **Authors & Venue:** Andrew R. Curtis, Jeffrey C. Mogul, Jean Tourrilhes, Praveen Yalagandula, Puneet Sharma, Sujata Banerjee — *ACM SIGCOMM 2011*
- **File:** `core/01_DevoFlow_Curtis_2011.pdf`
- **Core Idea:** Analyzes OpenFlow's control-plane bottleneck when every flow triggers controller setup and frequent statistics polling. Proposes devolving mice (microflow) forwarding to default switch rules while reserving explicit controller-driven rerouting strictly for significant elephant flows.
- **Why It Fits Your Project:**
  - **Validates your hybrid forwarding design:** Explains why `flow_scheduler.py` lets ONOS's default shortest-path forwarding handle all mice flows automatically and only installs explicit higher-priority per-flow rules once a flow exceeds 2 MB.
  - **Justifies polling interval trade-offs:** Gives theoretical grounding for why your controller polls ONOS at `0.5 s` intervals rather than inspecting every packet, and helps you discuss control-plane overhead vs. detection delay in your report and viva.

---

### 2. PIAS: Practical Information-Agnostic Flow Scheduling for Commodity Data Centers
- **Authors & Venue:** Wei Bai, Li Chen, Kai Chen, Dongsu Han, Chen Tian, Hao Wang — *USENIX NSDI 2015* (extended in *IEEE/ACM Transactions on Networking, 2017*)
- **File:** `core/02_PIAS_Bai_2015_NSDI.pdf`
- **Core Idea:** Emulates Shortest Job First (SJF) without prior knowledge of flow sizes by starting every flow in the highest-priority class and progressively demoting it as its cumulative bytes sent cross predefined byte thresholds (Multi-Level Feedback Queueing).
- **Why It Fits Your Project:**
  - **Direct conceptual blueprint for your express-to-bulk demotion:** Just like PIAS assumes no prior flow-size knowledge and starts every flow at highest priority before demoting long flows at a byte threshold, your topology starts every new flow on the low-latency **Express** path and demotes it to a **Bulk** path after **2 MB**.
  - **Directly aligns with your evaluation metrics:** Uses short-flow tail latency and Flow Completion Time (FCT) as primary success criteria, mirroring your `< 10 ms` mice P95 latency SLA and completion-time evaluation in `run_experiments.py`.

---

### 3. An Adaptable and Agnostic Flow Scheduling Approach for Data Center Networks (AWAFS)
- **Authors & Venue:** Sergio Armando Gutiérrez, Juan Felipe Botero, John Willian Branch — *arXiv:2203.00548 (2022)*
- **File:** `core/03_AWAFS_Gutierrez_2022.pdf`
- **Core Idea:** Improves upon static-threshold information-agnostic schedulers (like PIAS) by continuously monitoring traffic statistics and dynamically adapting demotion thresholds so short flows remain protected under shifting workloads without starving long flows.
- **Why It Fits Your Project:**
  - **Directly validates your Adaptive Mode (Swarm Fix):** Your project's key boundary case—dozens of parallel medium-sized flows sitting just under the 2 MB threshold and saturating the express link—is the exact failure mode of static thresholds. AWAFS provides academic backing for dynamically lowering your threshold from **2 MB → 0.3 MB** whenever express link load exceeds **70%**.

---

### 4. Management of Data Center SDN Based on the Modified DevoFlow Approach
- **Authors & Venue:** Mykola Nesterenko, Anton Marinov — *Advanced Information Technology, No. 1(4), 2025*
- **File:** `core/04_Modified_DevoFlow_Nesterenko_2025.pdf`
- **Core Idea:** Extends DevoFlow for modern SDN data centers by explicitly classifying traffic into **mice, medium, and elephant flows**, and introducing a load-aware heuristic for switch-to-controller statistics reporting intervals.
- **Why It Fits Your Project:**
  - **Bridges DevoFlow to your three-tier traffic behavior:** Most classic papers only consider binary mice vs. elephant traffic. This recent (2025) paper explicitly addresses **medium flows** alongside mice and elephants, directly supporting your boundary-case analysis of medium-flow swarms and your polling-based load balancing.

---

### 5. Flow Management Mechanism in Software-Defined Network
- **Authors & Venue:** Eugene Tan, Yung-Wey Chong, Mohammed F. R. Anbar — *Computers, Materials & Continua (Tech Science Press), Vol. 70, No. 1, 2022 (published online 2021)*
- **File:** `core/05_Flow_Management_SDN_Tan_Chong_2022.pdf`
- **Core Idea:** Separates microflows (handled by default switch forwarding) from elephant flows (detected via threshold monitoring and rerouted away from congested links using an SDN controller's **REST API**).
- **Why It Fits Your Project:**
  - **Closest implementation architecture match:** Directly mirrors your `flow_scheduler.py —REST—> ONOS —OpenFlow—> Mininet OVS` control loop, validating the practical use of northbound REST APIs for proactive elephant rerouting and congestion avoidance.

---

### 6. Flow-Aware Elephant Flow Detection for Software-Defined Networks
- **Authors & Venue:** Mosab Hamdan, Bushra Mohammed, Usman Humayun, Ahmed Abdelaziz, Suleman Khan, M. Akhtar Ali, Muhammad Imran, Muhammad Nadzir Marsono — *IEEE Access, Vol. 8, 2020*
- **File:** `core/06_Flow_Aware_Elephant_Detection_Hamdan_2020.pdf`
- **Core Idea:** Critiques fixed, preset byte thresholds in SDN elephant detection for failing under varying traffic conditions and proposes a dynamic, flow-aware detection pipeline that filters mice flows early while keeping controller overhead low.
- **Why It Fits Your Project:**
  - **Strengthens your Problem Statement & Motivation:** Provides strong peer-reviewed evidence for *why* a static 2 MB threshold alone breaks down under bursty/medium-flow traffic, justifying why you implemented both static and adaptive modes in `flow_scheduler.py` and compared them across your 14 test scenarios.

---

### 7. Real-time Detection, Isolation and Monitoring of Elephant Flows using Commodity SDN System
- **Authors & Venue:** Sharat Chandra Madanapalli, Minzhao Lyu, Himal Kumar, Hassan Habibi Gharakheili, Vijay Sivaraman — *IEEE/IFIP NOMS 2018*
- **File:** `core/07_Realtime_Elephant_Commodity_SDN_Madanapalli_2018.pdf`
- **Core Idea:** Demonstrates real-time elephant flow detection and **isolation** on commodity OpenFlow switches using hardware/switch flow-table counters and reactive high-priority 5-tuple rules.
- **Why It Fits Your Project:**
  - **Validates commodity OpenFlow isolation:** Confirms that isolating heavy flows using higher-priority per-flow OpenFlow rules and switch byte counters (as your controller does with OVS + ONOS) is practical at line rate without requiring custom ASICs or P4 hardware.

---

### 8. Mahout: Low-Overhead Datacenter Traffic Management using End-Host-Based Elephant Detection
- **Authors & Venue:** Andrew R. Curtis, Wonho Kim, Praveen Yalagandula — *IEEE INFOCOM 2011*
- **File:** `core/08_Mahout_Curtis_2011.pdf`
- **Core Idea:** Moves elephant flow detection from switch counter polling to an OS shim layer at end hosts that monitors socket buffers and marks packets via DSCP to alert the SDN controller much faster than switch polling.
- **Why It Fits Your Project:**
  - **Essential architectural trade-off baseline (Related Work & Viva Defense):** Explains the classic trade-off between **switch-counter polling** (your design: zero end-host OS changes, works with any application/host, `~0.5 s` detection delay) vs. **end-host detection** (Mahout: lower detection delay, but requires modifying every host's OS kernel/shim). Great answer if asked in your viva: *"Why didn't you detect elephants at the host?"*

---

## 3. Optional Supporting Papers (6 Papers for Related Work & Future Work)

| # | Paper (Author, Year) | Status / File | Role in Report / Viva |
|---|---|---|---|
| **9** | **Elephant Flow Detection Mechanism in SDN-Based DCNs (ADU)** (Tang et al., 2020) | DOI: `10.1155/2020/8888375` (Wiley/ResearchGate — bot-blocked for direct CLI download) | Modern end-host-assisted detection baseline (follow-up to Mahout) to contextualize your **detection delay** metric. |
| **10** | **TinyFlow: Breaking Elephants Down Into Mice** (Xu & Li, 2014) | `supporting/10_TinyFlow_Xu_Li_2014.pdf` | Contrasting OpenFlow byte-counter strategy: splits elephants across random egress ports every 10 KB instead of demoting them to dedicated bulk paths (helps justify why path isolation avoids TCP packet reordering). |
| **11** | **PolicyCache-SDN / EnvelopeTC** (Jia et al., 2026) | `supporting/11_PolicyCache_SDN_Jia_2026.pdf` | Strong **Future Work** citation (2026): shows how hierarchical edge policy caches can eliminate centralized polling latency at 1,000+ host scale. |
| **12** | **Intelligent Load Balancing in Data Center SDN (D22DQN)** (Gilliard et al., 2024) | DOI: `10.1002/ett.4967` (Wiley — subscription/ResearchGate) | **Related Work / Future Work** contrast: deep RL (DDQN + CNN) load balancing for elephant+mice traffic on a Mininet fat-tree, contrasting your fast, explainable deterministic heuristic against heavier ML controllers. |
| **13** | **FCOPPA: Intelligent Load Balancing Strategy in SD-DCN** (Pacôme et al., 2024) | ResearchGate (Far East J. Academic Math., Vol. 117, No. 2, 2024) | Alternative ML/DQN Mininet fat-tree citation (pair with or choose over #12). |
| **14** | **Luopan: Sampling-Based Load Balancing in Data Center Networks** (Wang et al., 2018) | DOI: `10.1109/TPDS.2018.2858815` (IEEE TPDS — subscription/ResearchGate) | Supports your **Link-Failure / Topological Asymmetry** test scenario by showing why equal-cost static hashing fails when a link fails and why load-aware path selection is required. |

---

## 4. Quick Section-by-Section Citation Map for Your Report

- **Introduction & Problem Statement (Elephant vs. Mice Queuing Delay):** DevoFlow (#1), PIAS (#2), Hamdan et al. (#6)
- **System Design (Express vs. Bulk Path + ONOS REST/OpenFlow Polling):** DevoFlow (#1), PIAS (#2), Tan & Chong (#5), Madanapalli et al. (#7)
- **Boundary Case & Adaptive Swarm Mitigation (2 MB → 0.3 MB at >70% Load):** AWAFS (#3), Modified DevoFlow (#4), Hamdan et al. (#6)
- **Design Trade-Offs (Polling vs. End-Host Detection / Packet Splitting):** Mahout (#8), ADU (#9), TinyFlow (#10)
- **Link Failure & Multi-Path Resilience:** Luopan (#14)
- **Future Work (Scaling Beyond 0.5 s Centralized Polling / ML Scheduling):** PolicyCache-SDN (#11), D22DQN (#12)
