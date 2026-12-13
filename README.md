# IARM: Interference-Aware Multi-Resource Optimization for Containerized Cloud Workloads

An autonomous **Single Hybrid MAPE-K Agent** and interactive **FastAPI Observability Dashboard** for detecting, reasoning about, and mitigating multi-resource performance interference (**CPU, Memory, Disk I/O, and Network**) in Kubernetes environments.

---

## 1. Problem Statement

In cloud environments, multiple containers run on shared physical or virtual machines and compete for **CPU, Memory, Disk I/O, and Network bandwidth**. When one co-located background container ("aggressor") consumes excessive shared resources, the latency and performance of critical latency-sensitive online applications ("victims") degrade significantly.

Existing resource-management approaches typically focus on single resources or isolated mechanisms (such as static CPU limits, horizontal autoscaling, or standalone network shaping). There is a need for an intelligent resource manager inside Kubernetes that can:
1. Continuously monitor **all four shared resources** together,
2. Identify **when** co-located workloads degrade application SLOs,
3. Pinpoint **which exact resource and workload** caused the interference (**Root-Cause Reasoning**), and
4. Dynamically optimize shared resource allocation with reliable fallback protection.

---

## 2. Objectives

1. **Multi-Resource Telemetry Collection:** Monitor real-time **CPU, Memory, Disk I/O, and Network** utilization alongside Linux Pressure Stall Information (PSI) and application latency from Kubernetes pods.
2. **Interference Detection:** Detect sustained Service Level Objective (SLO) violations caused by co-located workloads while avoiding transient false positives via consecutive-window validation.
3. **Root-Cause Reasoning:** Identify *which specific resource* (CPU, Memory, Disk I/O, Network, or Multi-Resource) and *which co-located deployment* caused the performance degradation, generating human-readable explanations.
4. **Dynamic Resource Optimization & Fallback Mitigation:** Automatically mitigate interference using resource-specific Kubernetes throttling (`kubectl patch`), with multi-level escalation (**Node Isolation Rescheduling → Priority Scale-Down**) if initial throttling fails to restore SLO.
5. **Fault-Tolerant Agent Design & Visualization:** Protect against single-agent failures via deterministic rule fallbacks, Kubernetes `livenessProbe` self-healing, and workload `PriorityClass` separation, exposed through a live FastAPI web dashboard.

---

## 3. System Design

### 3.1 Specific Interference Mechanisms Targeted (4 Resources)

Rather than treating each resource generically, IARM models one specific, measurable kernel-level contention mechanism per resource:

| Resource | Specific Bottleneck Modeled | Telemetry Counters Monitored | Victim Workload | Aggressor Workload |
| :--- | :--- | :--- | :--- | :--- |
| **CPU** | **CFS Runqueue Contention / CPU Share Starvation** | `/sys/fs/cgroup/cpu.stat` (`usage_usec` %), `/sys/fs/cgroup/cpu.pressure` (`some avg10`) | `/work` (compute loop) | `stress-ng --cpu` (`iarm-cpu-aggressor`) |
| **Memory** | **Memory Saturation, Page-Reclaim & Major Page-Fault Thrashing** | `memory.current / memory.max` ratio, `memory.pressure` (`some avg10`), `memory.stat` (`pgmajfault`) | `/work/memory` (page-stride buffer scan) | `stress-ng --vm --vm-keep` (`iarm-memory-aggressor`) |
| **Disk I/O** | **Synchronous Block Write/Read Bandwidth & IOPS Queue Saturation** | `io.stat` (`rbytes`/`wbytes` MiB/s, `rios`/`wios` IOPS), `io.pressure` (`some avg10`) | `/work/disk` (write + `os.fsync` + read) | `stress-ng --hdd --hdd-opts sync` (`iarm-disk-aggressor`) |
| **Network** | **Shared Node NIC Egress/Ingress Bandwidth Saturation & Queueing** | `/proc/net/dev` (`rx_bytes`/`tx_bytes` MiB/s, packet drops) | `/work/network` (HTTP payload transfer) | `net_stress.py` HTTP + UDP burst (`iarm-network-aggressor`) |

### 3.2 Cluster Topology & Isolation Design

- **Cluster (`kind-config.yaml`):** 3-node Kind Kubernetes cluster (`iarm`, Kubernetes `v1.37.0`)
  - **`iarm-control-plane`:** Runs Kubernetes system components (`kube-apiserver`, `etcd`, `kube-scheduler`, `kube-controller-manager`, `coredns`, `local-path-provisioner`, `kindnet`, `kube-proxy` — 9 system pods).
  - **`iarm-worker` (Label: `iarm.dev/worker=one`):** Kept free of application pods at baseline (2 system pods) to serve as the **clean isolation target** during fallback rescheduling.
  - **`iarm-worker2` (Label: `iarm.dev/worker=two`):** Main co-location experiment node running `iarm-victim` (`1` pod) alongside scaled aggressor deployments (`0` at baseline; `8–24` during tests).

### 3.3 Single-Agent Fault Tolerance (3-Layer Fallback)

1. **AI / Reasoning Fallback (`controller/reasoner.py`):** An optional external LLM explainer falls back automatically to the deterministic rule-based root-cause engine on error or timeout (`deterministic_fallback`).
2. **Mitigation Escalation Ladder (`controller/mitigator.py`):**
   - **Level 1 (Resource-Specific Throttle):** Tightens CPU limit (`250m`), caps memory (`160Mi`) & halves replicas, throttles Disk I/O aggressor, or applies CNI bandwidth cap (`10M`).
   - **Level 2 Fallback (Node Isolation):** If SLO remains violated after `verify_grace_windows`, patches the culprit's `nodeSelector` from `iarm.dev/worker: two` to `iarm.dev/worker: one` (`NODE_ISOLATION_RESCHEDULE`).
   - **Level 3 Fallback (Priority Load Shedding):** Scales down low-priority aggressor replicas (`PRIORITY_SCALE_DOWN`).
3. **Agent Crash & Scheduling Guardrails (`kubernetes/agent-rbac-deployment.yaml`, `kubernetes/priority-classes.yaml`):**
   - Kubernetes `livenessProbe` monitors the agent heartbeat (`IARM_HEARTBEAT_PATH`) and restarts the agent automatically on crash.
   - `PriorityClass` protects `iarm-victim` (`iarm-victim-high` = `100000`) over aggressors (`iarm-aggressor-low` = `1000`).

---

## 4. Architecture

IARM implements a **Single Hybrid MAPE-K Autonomous Agent** (`IARMAgent` in `controller/agent.py`) for global visibility across all worker nodes without conflicting multi-agent actions:

```mermaid
flowchart TB
    UI["FastAPI Web Dashboard<br/>(controller/dashboard.py :8090)"] <-->|REST API / Status| AG

    subgraph AG["Single Hybrid MAPE-K Agent (controller/agent.py)"]
        M["1. Monitor<br/>(controller/live_monitor.py)<br/>Latency + cgroup v2 + PSI + Co-location"]
        D["2. Detect<br/>(controller/detector.py)<br/>Multi-Resource Contention Scoring & Streak"]
        R["3. Reason<br/>(controller/reasoner.py)<br/>Culprit Identification & Root-Cause Summary"]
        C["4. Correct & Escalate<br/>(controller/mitigator.py)<br/>Level 1 Throttle -> Level 2 Isolate -> Level 3 Scale"]
        M --> D --> R --> C
    end

    C -->|kubectl patch / scale| K8S["Kubernetes API (iarm-control-plane)"]
    K8S -->|Schedules / Throttles| W2["iarm-worker2 (Victim + Aggressors)"]
    K8S -->|Level 2 Isolation| W1["iarm-worker (Backup Isolation Node)"]
    W2 -->|Telemetry & Latency| M
```

### Repository Structure

```text
E:\IARM
├── kind-config.yaml                         # 3-node Kind cluster definition
├── SYSTEM_DESIGN.md                         # Detailed design & viva reference
├── README.md                                # Project documentation
├── controller/
│   ├── agent.py                             # Single MAPE-K autonomous agent loop
│   ├── live_monitor.py                      # Parallel cgroup v2, PSI, network & latency sampler
│   ├── detector.py                          # CPU & MultiResourceInterferenceDetector
│   ├── reasoner.py                          # Root-cause diagnosis engine + deterministic fallback
│   ├── mitigator.py                         # 3-level Kubernetes mitigation & escalation planner
│   ├── dashboard.py                         # FastAPI backend + interactive web UI (:8090)
│   ├── run_live_experiment.py               # Automated live Kind cluster experiment runner
│   ├── evaluate_multi_resource.py           # 6-scenario multi-resource benchmark (SimCluster)
│   └── test_detector.py                     # Unit & API test suite (9 tests)
├── kubernetes/
│   ├── priority-classes.yaml                # iarm-victim-high (100000) & iarm-aggressor-low (1000)
│   ├── victim-deployment.yaml               # Victim pod pinned to worker2
│   ├── victim-service.yaml                  # ClusterIP service on port 8000
│   ├── cpu-aggressor.yaml                   # CPU aggressor deployment
│   ├── memory-aggressor.yaml                # Memory aggressor deployment
│   ├── disk-aggressor.yaml                  # Disk I/O aggressor deployment
│   ├── network-aggressor.yaml               # Network aggressor deployment
│   └── agent-rbac-deployment.yaml           # In-cluster RBAC + self-healing livenessProbe YAML
├── workloads/
│   ├── victim/                              # FastAPI victim app (main.py, Dockerfile, requirements.txt)
│   └── aggressors/                          # CPU, Memory, Disk, Network stress Dockerfiles
└── results/                                 # Recorded baseline, live & benchmark CSV results
```

---

## 5. Configuration

### 5.1 Node & Hardware Specifications (Observed via `kubectl`)
- **Nodes:** `iarm-control-plane` (`172.19.0.4`), `iarm-worker` (`172.19.0.2`, `iarm.dev/worker=one`), `iarm-worker2` (`172.19.0.3`, `iarm.dev/worker=two`)
- **Per-Node Capacity:** `16` vCPUs, `7,841,440 Ki` (~`7.48 GiB`) RAM, max `110` pods
- **OS / Kernel / Runtime:** `Debian GNU/Linux 13 (trixie)`, Kernel `6.18.33.2-microsoft-standard-WSL2` (`amd64`), `containerd://2.3.4`

### 5.2 Pod Resource Configuration
| Deployment | PriorityClass | Requests (CPU / RAM) | Limits (CPU / RAM) | Node Selector |
| :--- | :--- | :--- | :--- | :--- |
| `iarm-victim` | `iarm-victim-high` (`100000`) | `200m` / `128Mi` | `1000m` / `512Mi` | `iarm.dev/worker: two` |
| `iarm-cpu-aggressor` | *(default `0`)* | `500m` / `128Mi` | `1000m` / `256Mi` | `iarm.dev/worker: two` |
| `iarm-memory-aggressor` | `iarm-aggressor-low` (`1000`) | `100m` / `192Mi` | `500m` / `256Mi` | `iarm.dev/worker: two` |
| `iarm-disk-aggressor` | `iarm-aggressor-low` (`1000`) | `100m` / `128Mi` | `500m` / `256Mi` | `iarm.dev/worker: two` |
| `iarm-network-aggressor` | `iarm-aggressor-low` (`1000`) | `100m` / `64Mi` | `500m` / `128Mi` | `iarm.dev/worker: two` |

### 5.3 Detector Thresholds (`MultiResourceInterferenceDetector`)
- **Latency SLO:** `120.0 ms` default (`115.0 ms` in dashboard live mode; `100–110 ms` in live experiment script)
- **Consecutive Positive Windows:** `3` default (`2` in live experiment & dashboard live mode)
- **Normalized Resource Thresholds (`score = metric / threshold >= 1.0`):**
  - `CPU`: `50.0%` aggressor CPU or `10.0%` CPU PSI (`avg10`)
  - `MEMORY`: `0.75` memory ratio (`current/max`), `5.0%` memory PSI, or `5` major page faults/window
  - `DISK_IO`: `15.0 MiB/s`, `200.0 IOPS`, or `5.0%` IO PSI
  - `NETWORK`: `20.0 MiB/s` or `1` packet drop/window

---

## 6. Methodology

1. **Co-Location Filtering:** For each control cycle, `live_monitor.py` identifies `victim_node` (`iarm-worker2`) and filters running aggressor pods hosted on the same node.
2. **Dual-Snapshot Telemetry Sampling:** Using `ThreadPoolExecutor`, the agent reads `/sys/fs/cgroup` and `/proc/net/dev` counters at $t_1$ and $t_2$ (`3s` apart) alongside the median of `3` HTTP probes to `iarm-victim`.
3. **Multi-Resource Contention Scoring:** `detector.py` computes a dimensionless score for each resource ($\max(\text{metric}_i / \text{threshold}_i)$). When `latency_ms > SLO`, `colocated == True`, and at least one resource scores $\ge 1.0$ for $k$ consecutive windows, interference is confirmed. If multiple resources are active and within `1.25x` of the top score, status is flagged `MULTI_RESOURCE_INTERFERENCE`; otherwise the dominant resource is selected as `primary_resource`.
4. **Root-Cause Diagnosis:** `reasoner.py` ranks co-located `aggressor_profiles` on the bottleneck metric, identifies the culprit deployment, and constructs an evidence-backed diagnosis explaining both the active bottleneck and why other resources were ruled out.
5. **Closed-Loop Mitigation & Escalation:** `mitigator.py` dispatches the Level 1 action for `primary_resource`. `agent.py` transitions to `VERIFYING_RECOVERY`; if latency fails to return below SLO within `verify_grace_windows`, it automatically escalates to **Level 2 (`NODE_ISOLATION_RESCHEDULE`)** and then **Level 3 (`PRIORITY_SCALE_DOWN`)**.

---

## 7. Experiments Performed

### How to Run
```powershell
# 1. Run unit & dashboard API tests
python -m unittest discover -s controller -v

# 2. Launch FastAPI Web Dashboard (Live K8s Mode & Simulation Mode)
python controller/dashboard.py
# Open http://127.0.0.1:8090 (API docs: http://127.0.0.1:8090/docs)

# 3. Run automated live Kind cluster experiment
kubectl port-forward svc/iarm-victim 8000:8000 -n iarm-workloads
python controller/run_live_experiment.py

# 4. Run 6-scenario offline multi-resource benchmark
python controller/evaluate_multi_resource.py
```

### Experiments Executed
1. **CPU Prototype Experiment (`results/final_cpu_experiment.csv` & `results/live_cpu_monitor.csv`):** Baseline (0 aggressors) vs. 24 co-located CPU aggressors vs. replica reduction to 8.
2. **Live Multi-Resource Kind Experiment (`results/live_multi_resource_experiment.csv` + Live Dashboard Run):** Live Baseline, 18 CPU aggressors (Level 1 quota throttling), and 14 Network aggressors (testing real Level 1 → Level 2 → Level 3 fallback escalation).
3. **Live Disk Telemetry Probe:** Verified `iarm-disk-aggressor` (6 pods) produces `62.30 MiB/s` and `997.26 IOPS` while CPU stayed at `47.15%` (`< 50%` threshold).
4. **6-Scenario Multi-Resource Benchmark (`results/multi_resource_results.csv`):** Evaluated `cpu_only`, `memory_only`, `disk_io_only`, `network_only`, `multi_cpu_and_disk`, and `disk_with_fallback_escalation` through the full `IARMAgent` pipeline.

---

## 8. Results

### 8.1 Live Kind Kubernetes Results

| Experiment / Source | Condition | Victim Latency Before | Agent Detection & Action | Victim Latency After | Reduction |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Live CPU Prototype** (`final_cpu_experiment.csv`) | `0` vs `24` CPU pods → `8` pods | `50.14 ms` baseline → `236.61 ms` | `CPU_INTERFERENCE` → scaled to `8` pods | `63.67 ms` | `-73.1%` |
| **Live Multi-Resource Script** (`live_multi_resource_experiment.csv`) | `18` `iarm-cpu-aggressor` pods | `26.89–27.52 ms` baseline → `143.77 ms` | `CPU` (`26.965`) → Level 1 `CPU_QUOTA_THROTTLE` (`250m`) | `68.59 ms` | `-52.3%` |
| **Live Dashboard Run** (observed UI) | `18` `iarm-cpu-aggressor` pods | Peak `435.3 ms` | `CPU` (`8.99` post-cap, `449.3%`) → Level 1 `CPU_QUOTA_THROTTLE` (`250m`) | `67.9 ms` | `-84.4%` |
| **Live Network + Fallback** (`live_multi_resource_experiment.csv`) | `14` `iarm-network-aggressor` pods | `139.91 ms` (Network score `16.483`) | `NETWORK` → Level 1 (`10M`) → **Level 2 Isolate** → **Level 3 Scale (`14→4→1`)** | Network score `16.483 → 0.0` (`113.32 ms`) | Contention eliminated |

### 8.2 Multi-Resource 6-Scenario Benchmark (`results/multi_resource_results.csv`)

| Scenario | Peak Latency | Post-Mitigation Latency | Reduction | Detected Primary | Executed Strategy (Level) | Recovered |
| :--- | :---: | :---: | :---: | :--- | :--- | :---: |
| `cpu_only` | `249.30 ms` | `75.06 ms` | **69.9%** | `CPU` | `CPU_QUOTA_THROTTLE` (Level 1) | Yes |
| `memory_only` | `194.50 ms` | `52.38 ms` | **73.1%** | `MEMORY` | `MEMORY_CAP_AND_REDUCE` (Level 1) | Yes |
| `disk_io_only` | `248.90 ms` | `71.06 ms` | **71.5%** | `DISK_IO` | `DISK_IO_ISOLATE_AND_THROTTLE` (Level 1) | Yes |
| `network_only` | `213.70 ms` | `75.66 ms` | **64.6%** | `NETWORK` | `NETWORK_BANDWIDTH_CAP` (Level 1) | Yes |
| `multi_cpu_and_disk` | `446.90 ms` | `94.82 ms` | **78.8%** | `CPU` then `DISK_IO` | Throttled CPU, then `DISK_IO_ISOLATE_AND_THROTTLE` | Yes |
| `disk_with_fallback_escalation` | `248.90 ms` | `51.30 ms` | **79.4%** | `DISK_IO` | `NODE_ISOLATION_RESCHEDULE` (Level 2) | Yes |

### 8.3 Automated Verification
- **`python -m unittest discover -s controller -v`:** **9 / 9 tests passing** (CPU detection, Memory/Disk/Network detection, LLM failure fallback, Level 1→2 escalation recovery, and FastAPI dashboard lifecycle).

---

## 9. Comparison with Existing Approaches

| Feature / Capability | Static K8s Limits (`requests`/`limits`) | Single-Resource Autoscaler (HPA / CPU-only) | Proposed **IARM Agent** |
| :--- | :--- | :--- | :--- |
| **Resources Monitored** | None dynamically | Usually CPU or Memory only | **All 4** (CPU, Memory, Disk I/O, Network + PSI) |
| **Detects Co-Location Interference** | No | No (ignores noisy neighbors) | **Yes** (`victim_node` + SLO + resource scoring) |
| **Root-Cause Explanation ("Why")** | No | No | **Yes** (`InterferenceReasoner` pinpoints resource & culprit pod) |
| **Mitigation Strategy** | Static upfront limits | Scale replicas blindly | **Targeted Level 1 throttle** (preserves pods) + **Level 2/3 fallback** |
| **Multi-Resource Contention** | Fails when bottleneck shifts | Misses Disk / Network / Memory coupling | **Yes** (scores all 4 simultaneously & resolves sequentially) |
| **Failure / SPOF Handling** | Static only | N/A | **3-layer safety** (rule fallback, escalation ladder, `livenessProbe` + `PriorityClass`) |

---

## 10. Performance Analysis

1. **Latency Recovery Without Pod Eviction (Level 1):** In live Kind CPU tests, dynamic CPU quota throttling (`1000m → 250m`) restored Victim latency from `143.77 ms` to `68.59 ms` (and from `435.3 ms` peak to `67.9 ms` on the live dashboard) while keeping all `18` aggressor pods running — improving cluster utilization compared to immediate pod termination.
2. **Multi-Resource Separation Accuracy:** Live telemetry showed `6` Disk aggressors generated `62.30 MiB/s` (`997.26 IOPS`) while keeping CPU at `47.15%` (`< 50%` threshold), proving the scoring model cleanly distinguishes `DISK_IO` from `CPU`. Similarly, `14` Network aggressors scored `16.483` on `NETWORK` vs. `3.213` on `CPU`.
3. **Resilience of Escalation Fallback:** When Kind's default `kindnet` CNI ignored Level 1 bandwidth annotations during live Network interference, the agent automatically escalated through Level 2 (`NODE_ISOLATION_RESCHEDULE`) and Level 3 (`PRIORITY_SCALE_DOWN`), reducing network contention from `16.483` to `0.0`.
4. **Hardware Observation (Live vs. Simulation Scope):** On a high-speed NVMe SSD and `7.48 GiB` host VM, Disk I/O and Memory aggressors produce accurate live cgroup telemetry (`io.stat`, `memory.current`), though NVMe/RAM headroom absorbs moderate pressure without always breaching `120 ms` victim latency. Simulation Mode (`SimCluster`) validates those exact detector, reasoner, and escalation code paths across all 4 resources.

---

## 11. Conclusion

IARM demonstrates that a **single hybrid MAPE-K agent** can effectively detect cross-container interference across **CPU, Memory, Disk I/O, and Network**, explain the exact root cause behind application SLO violations, and dynamically rebalance Kubernetes resource allocations with multi-level fallback guarantees. Live Kubernetes experiments and multi-resource benchmarks confirm **52%–84% latency recovery** while preserving background workload availability whenever possible.

### Future Scope
- Integrate native Linux eBPF / `tc` and cgroup `io.max` DaemonSet hooks for kernel-level Disk IOPS and Network shaping regardless of CNI plugin.
- Add predictive ML forecasting (e.g., time-series/bandit models) to preemptively prevent interference before SLO violations occur.

---

## 12. Author

- **Name:** `[Your Name]`
- **Roll Number / ID:** `[Your Roll Number]`
- **Course / Project:** Cloud Computing Research Project — *Interference-Aware Multi-Resource Optimization for Containerized Cloud Workloads*
- **Guide:** `[Guide / Sir Name]`
- **Institution:** `[Your Department / College Name]`
