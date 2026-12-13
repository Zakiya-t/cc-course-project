# IARM: Interference-Aware Multi-Resource Optimization for Kubernetes

## 1. System Architecture (Single Hybrid MAPE-K Agent)

Per the problem statement, **1 Single Autonomous Intelligent Agent** (`IARMAgent` in `controller/agent.py`) manages shared resources inside Kubernetes using a **MAPE-K** loop:

```mermaid
flowchart LR
    M["Monitor<br/>(cgroup v2 + PSI + Victim Latency)"] --> D["Detect<br/>(MultiResourceInterferenceDetector)"]
    D --> R["Reason<br/>(InterferenceReasoner: Why & Which Pod)"]
    R --> P["Correct / Optimize<br/>(MitigationPlanner: 3-Level Fallback)"]
    P -->|kubectl patch / scale| K8S["Kubernetes Worker Nodes<br/>(Victim + Aggressor Pods)"]
    K8S --> M
```

### Why 1 Single Hybrid Agent (Not Multi-Agent or Pure LLM)?
1. **Global Node Visibility:** A single agent sees all worker nodes (`iarm-worker` and `iarm-worker2`) simultaneously, avoiding conflicting decisions when rescheduling pods between nodes.
2. **Deterministic Fast Path + AI Reasoning:** Real-time detection and `kubectl` actions run deterministically (millisecond latency, zero hallucination, works offline in Kind). An optional LLM explainer hook in `controller/reasoner.py` enhances natural-language root-cause reports, with automatic fallback to the deterministic rule engine if the LLM fails.

---

## 2. Specific Interference Model per Resource (4 Resources)

| Resource | Specific Interference Phenomenon | Exact Telemetry Metrics | Victim Endpoint | Aggressor Workload | Primary Mitigation |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **CPU** | CFS Runqueue Contention & CPU Share Starvation | `cpu.stat` (`usage_usec` %), `cpu.pressure` (`some avg10`), co-location | `/work` | `stress-ng --cpu` | Patch CPU `limits` down (`250m`) |
| **Memory** | Page-Reclaim & Major Page-Fault Thrashing | `memory.current`/`memory.max` ratio, `memory.pressure`, `memory.stat` (`pgmajfault`) | `/work/memory` | `stress-ng --vm --vm-keep` | Cap memory `limits` (`160Mi`) & reduce replicas |
| **Disk I/O** | Synchronous Block Write/IOPS Queue Saturation | `io.stat` (`rbytes`/`wbytes` MiB/s + `rios`/`wios` IOPS), `io.pressure` | `/work/disk` (`fsync`) | `stress-ng --hdd --hdd-opts sync` | Throttle & reduce I/O aggressor replicas / isolate node |
| **Network** | Shared Node NIC Bandwidth Saturation & Queueing | `/proc/net/dev` (`rx_bytes`/`tx_bytes` MiB/s + packet drops) | `/work/network` | `net_stress.py` HTTP+UDP flood | Apply CNI `egress/ingress-bandwidth` cap (`10M`) |

---

## 3. Single Point of Failure (SPOF) & 3-Layer Fallback Design

1. **AI/Reasoning Failure Fallback (`controller/reasoner.py`):**
   If an external LLM explainer times out or errors, `InterferenceReasoner` immediately falls back to the deterministic rule-based root-cause engine (`reasoning_mode = "deterministic_fallback"`).
2. **Mitigation Failure Escalation (`controller/mitigator.py`):**
   After applying **Level 1** (resource-specific throttling), the agent monitors recovery for `verify_grace_windows`. If victim latency still exceeds SLO:
   - **Fallback Level 2:** Node isolation — patch `nodeSelector` to reschedule the culprit deployment off the victim's worker node.
   - **Fallback Level 3:** Priority load shedding — scale down the low-priority aggressor deployment.
3. **Agent Crash / Kubernetes Guardrails (`kubernetes/agent-rbac-deployment.yaml` & `kubernetes/priority-classes.yaml`):**
   - The agent writes a heartbeat file (`IARM_HEARTBEAT_PATH`) checked by a Kubernetes `livenessProbe`, so Kubernetes automatically restarts it if it hangs or crashes.
   - `PriorityClass` (`iarm-victim-high` = `100000` vs. `iarm-aggressor-low` = `1000`) and pod `requests`/`limits` protect the victim even while the agent restarts.

---

## 4. How to Run Today (Step-by-Step)

### A. One-Command Web UI Demo (FastAPI Dashboard — Recommended for Viva/Demo)
```powershell
python controller/dashboard.py
```
Then open **http://127.0.0.1:8090** in your browser (Swagger API docs at **http://127.0.0.1:8090/docs**).
- Click **Start Live K8s Agent** (auto-starts `kubectl port-forward` on `:8000`) and trigger **CPU**, **Memory**, **Disk I/O**, **Network**, or **Fallback Escalation** directly from the UI!
- Or click **Start Simulation Mode** to demo all 4 resources + multi-resource + escalation recovery instantly in real time.

### B. Offline Verification & Multi-Resource Benchmark (Runs immediately in Python)
```powershell
python -m unittest discover -s controller -v
python controller/evaluate_multi_resource.py
```

### B. Live Kind Kubernetes Deployment
1. Build updated images and load into Kind:
```powershell
docker build -t iarm-victim:v2 workloads/victim
docker build -t iarm-memory-aggressor:v1 workloads/aggressors/memory
docker build -t iarm-disk-aggressor:v1 workloads/aggressors/disk
docker build -t iarm-network-aggressor:v1 workloads/aggressors/network

kind load docker-image iarm-victim:v2 --name iarm
kind load docker-image iarm-memory-aggressor:v1 --name iarm
kind load docker-image iarm-disk-aggressor:v1 --name iarm
kind load docker-image iarm-network-aggressor:v1 --name iarm
```
2. Apply Kubernetes priority classes & aggressor deployments:
```powershell
kubectl apply -f kubernetes/priority-classes.yaml
kubectl apply -f kubernetes/memory-aggressor.yaml
kubectl apply -f kubernetes/disk-aggressor.yaml
kubectl apply -f kubernetes/network-aggressor.yaml
kubectl set image deployment/iarm-victim victim=iarm-victim:v2 -n iarm-workloads
```
3. Port-forward the victim service and run the autonomous agent:
```powershell
# Terminal 1
kubectl port-forward svc/iarm-victim 8000:8000 -n iarm-workloads

# Terminal 2: trigger any interference (e.g., disk or memory or cpu)
kubectl scale deployment/iarm-disk-aggressor --replicas=8 -n iarm-workloads

# Terminal 3: start the autonomous agent
python controller/agent.py
```
