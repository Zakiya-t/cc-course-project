"""
End-to-end Multi-Resource Evaluation Runner for IARM.
Runs the real MultiResourceInterferenceDetector, InterferenceReasoner,
MitigationPlanner, and IARMAgent across 6 scenarios (Baseline, CPU, Memory,
Disk I/O, Network, Multi-Resource CPU+Disk, and Escalation Fallback) and
writes results/multi_resource_results.csv.
"""

import csv
import sys
from pathlib import Path

CONTROLLER_DIR = Path(__file__).resolve().parent
ROOT = CONTROLLER_DIR.parent
sys.path.insert(0, str(CONTROLLER_DIR))

from agent import IARMAgent
from detector import MultiResourceInterferenceDetector
from mitigator import MitigationPlanner
from reasoner import InterferenceReasoner


class SimCluster:
    """Simulated Kubernetes deployment state responding to mitigator actions."""

    def __init__(self, scenario):
        self.scenario = scenario
        self.replicas = {
            "iarm-cpu-aggressor": 12 if "cpu" in scenario else 0,
            "iarm-memory-aggressor": 8 if "memory" in scenario else 0,
            "iarm-disk-aggressor": 8 if "disk" in scenario else 0,
            "iarm-network-aggressor": 8 if "network" in scenario else 0,
        }
        self.throttled = set()
        self.isolated = set()
        self.actions_taken = []

    def get_deployment(self, name):
        return {
            "spec": {
                "replicas": self.replicas.get(name, 8),
                "template": {
                    "spec": {
                        "containers": [{"name": name.replace("iarm-", "")}]
                    }
                },
            }
        }

    def patch_deployment(self, name, patch_obj):
        spec = patch_obj.get("spec", {})
        if "replicas" in spec:
            self.replicas[name] = spec["replicas"]
        tmpl_spec = spec.get("template", {}).get("spec", {})
        if "nodeSelector" in tmpl_spec:
            self.isolated.add(name)
        else:
            self.throttled.add(name)
        self.actions_taken.append(("patch", name))

    def scale_deployment(self, name, replicas):
        self.replicas[name] = replicas
        self.actions_taken.append(("scale", name, replicas))

    def observe(self):
        # Compute realistic victim latency and resource counters from active aggressors
        cpu_active = self.replicas["iarm-cpu-aggressor"]
        mem_active = self.replicas["iarm-memory-aggressor"]
        disk_active = self.replicas["iarm-disk-aggressor"]
        net_active = self.replicas["iarm-network-aggressor"]

        # If isolated off victim node, co-location drops to 0
        cpu_coloc = 0 if "iarm-cpu-aggressor" in self.isolated else cpu_active
        mem_coloc = 0 if "iarm-memory-aggressor" in self.isolated else mem_active
        disk_coloc = 0 if "iarm-disk-aggressor" in self.isolated else disk_active
        net_coloc = 0 if "iarm-network-aggressor" in self.isolated else net_active

        # Throttling reduces per-pod contention unless scenario forces escalation
        cpu_factor = 0.12 if "iarm-cpu-aggressor" in self.throttled else 1.0
        mem_factor = 0.30 if "iarm-memory-aggressor" in self.throttled else 1.0
        disk_factor = (
            0.85
            if ("escalate" in self.scenario and "iarm-disk-aggressor" in self.throttled)
            else (0.20 if "iarm-disk-aggressor" in self.throttled else 1.0)
        )
        net_factor = 0.15 if "iarm-network-aggressor" in self.throttled else 1.0

        cpu_pct = cpu_coloc * 75.0 * cpu_factor
        cpu_psi = min(60.0, cpu_pct / 25.0)

        mem_ratio = 0.96 * mem_factor if mem_coloc > 0 else 0.18
        mem_psi = 18.0 * mem_factor if mem_coloc > 0 else 0.0
        mem_faults = int(14 * mem_factor) if mem_coloc > 0 else 0

        disk_mb_s = disk_coloc * 9.5 * disk_factor
        disk_iops = disk_coloc * 140.0 * disk_factor
        disk_psi = min(55.0, disk_mb_s * 0.45)

        net_mb_s = net_coloc * 14.0 * net_factor
        net_drops = int(6 * net_factor) if net_coloc > 0 else 0

        base_latency = 49.5
        latency_ms = (
            base_latency
            + cpu_pct * 0.22
            + (145.0 if mem_ratio > 0.7 else 10.0 * mem_ratio)
            + disk_mb_s * 2.6
            + net_mb_s * 1.45
        )

        profiles = []
        if cpu_coloc:
            profiles.append({
                "deployment": "iarm-cpu-aggressor",
                "colocated_count": cpu_coloc,
                "cpu_percent": cpu_pct,
                "memory_ratio": 0.25,
                "disk_mb_s": 0.1,
                "net_mb_s": 0.1,
            })
        if mem_coloc:
            profiles.append({
                "deployment": "iarm-memory-aggressor",
                "colocated_count": mem_coloc,
                "cpu_percent": 15.0,
                "memory_ratio": mem_ratio,
                "disk_mb_s": 0.2,
                "net_mb_s": 0.1,
            })
        if disk_coloc:
            profiles.append({
                "deployment": "iarm-disk-aggressor",
                "colocated_count": disk_coloc,
                "cpu_percent": 18.0,
                "memory_ratio": 0.2,
                "disk_mb_s": disk_mb_s,
                "net_mb_s": 0.1,
            })
        if net_coloc:
            profiles.append({
                "deployment": "iarm-network-aggressor",
                "colocated_count": net_coloc,
                "cpu_percent": 12.0,
                "memory_ratio": 0.15,
                "disk_mb_s": 0.1,
                "net_mb_s": net_mb_s,
            })

        total_coloc = cpu_coloc + mem_coloc + disk_coloc + net_coloc

        return {
            "latency_ms": round(latency_ms, 2),
            "colocated": total_coloc > 0,
            "victim_node": "iarm-worker2",
            "colocated_aggressors": total_coloc,
            "cpu": {"aggressor_cpu_percent": cpu_pct, "pressure_avg10": cpu_psi},
            "memory": {
                "aggressor_memory_ratio": mem_ratio,
                "pressure_avg10": mem_psi,
                "victim_major_faults_delta": mem_faults,
            },
            "disk": {
                "aggressor_disk_mb_s": disk_mb_s,
                "aggressor_iops": disk_iops,
                "pressure_avg10": disk_psi,
            },
            "network": {
                "aggressor_net_mb_s": net_mb_s,
                "packet_drops_delta": net_drops,
            },
            "aggressor_profiles": profiles,
        }


def run_benchmark():
    scenarios = [
        ("cpu_only", ["cpu"]),
        ("memory_only", ["memory"]),
        ("disk_io_only", ["disk"]),
        ("network_only", ["network"]),
        ("multi_cpu_and_disk", ["cpu", "disk"]),
        ("disk_with_fallback_escalation", ["disk", "escalate"]),
    ]

    results_dir = ROOT / "results"
    results_dir.mkdir(exist_ok=True)
    out_csv = results_dir / "multi_resource_results.csv"

    rows = []
    print("\n=== IARM MULTI-RESOURCE EVALUATION BENCHMARK ===\n")

    for name, tags in scenarios:
        cluster = SimCluster(tags)
        agent = IARMAgent(
            detector=MultiResourceInterferenceDetector(consecutive_windows=3),
            reasoner=InterferenceReasoner(),
            mitigator=MitigationPlanner(executor=cluster),
            observation_fn=cluster.observe,
            verify_grace_windows=2,
        )

        peak_latency = 0.0
        detected_resource = "NONE"
        reasoning_summary = ""
        final_strategy = "NONE"
        escalation_level = 0
        final_latency = 0.0
        recovered = False

        for _ in range(10):
            status = agent.step_once()
            obs = status["last_observation"]
            det = status["last_detection"]
            rsn = status["last_reasoning"]
            act = status["last_action"]

            peak_latency = max(peak_latency, obs["latency_ms"])
            final_latency = obs["latency_ms"]

            if det["interference_detected"] and detected_resource == "NONE":
                detected_resource = det["primary_resource"]
                reasoning_summary = rsn["summary"]

            if act:
                final_strategy = act["strategy"]
                escalation_level = act["level"]

            if status["state"] == "RECOVERED":
                recovered = True
                break

        reduction_pct = ((peak_latency - final_latency) / peak_latency) * 100.0
        rows.append({
            "scenario": name,
            "peak_latency_ms": round(peak_latency, 2),
            "post_mitigation_latency_ms": round(final_latency, 2),
            "latency_reduction_pct": round(reduction_pct, 1),
            "detected_resource": detected_resource,
            "mitigation_strategy": final_strategy,
            "escalation_level": escalation_level,
            "recovered": recovered,
            "reasoning_summary": reasoning_summary,
        })

        print(f"Scenario: {name}")
        print(f"  Peak Latency:      {peak_latency:.2f} ms -> Post-Mitigation: {final_latency:.2f} ms (-{reduction_pct:.1f}%)")
        print(f"  Detected Resource: {detected_resource}")
        print(f"  Reasoning:         {reasoning_summary}")
        print(f"  Action (Level {escalation_level}):  {final_strategy} | Recovered: {recovered}\n")

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    print(f"Saved evaluation results to: {out_csv}")


if __name__ == "__main__":
    run_benchmark()
