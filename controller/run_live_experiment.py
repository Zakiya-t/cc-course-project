"""
Live Kind Kubernetes Multi-Resource Experiment Runner.
Runs IARMAgent against real Kubernetes pods for Baseline, CPU, and Network
interference (including live fallback escalation when Level 1 cannot mitigate),
and saves results/live_multi_resource_experiment.csv.
"""

import csv
import subprocess
import sys
import time
from pathlib import Path

CONTROLLER_DIR = Path(__file__).resolve().parent
ROOT = CONTROLLER_DIR.parent
sys.path.insert(0, str(CONTROLLER_DIR))

from agent import IARMAgent
from detector import MultiResourceInterferenceDetector
from live_monitor import NAMESPACE, collect_multi_resource_observation
from mitigator import MitigationPlanner
from reasoner import InterferenceReasoner


def kubectl(*args):
    result = subprocess.run(
        ["kubectl", *args],
        capture_output=True,
        text=True,
        timeout=120,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "kubectl error")
    return result.stdout.strip()


def reset_deployments():
    for dep in (
        "iarm-cpu-aggressor",
        "iarm-memory-aggressor",
        "iarm-disk-aggressor",
        "iarm-network-aggressor",
    ):
        kubectl("scale", f"deployment/{dep}", "-n", NAMESPACE, "--replicas=0")
    kubectl(
        "patch", "deployment", "iarm-cpu-aggressor", "-n", NAMESPACE,
        "--type=strategic",
        "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"},"containers":[{"name":"cpu-aggressor","resources":{"requests":{"cpu":"500m"},"limits":{"cpu":"1000m"}}}]}}}}',
    )
    kubectl(
        "patch", "deployment", "iarm-network-aggressor", "-n", NAMESPACE,
        "--type=strategic",
        "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"}}}}}',
    )
    time.sleep(3)


def run_phase(phase_name, victim_url, max_windows, stop_on_recover=True, slo_ms=110.0):
    agent = IARMAgent(
        detector=MultiResourceInterferenceDetector(
            latency_slo_ms=slo_ms,
            consecutive_windows=2,
        ),
        reasoner=InterferenceReasoner(),
        mitigator=MitigationPlanner(),
        observation_fn=lambda: collect_multi_resource_observation(victim_url),
        verify_grace_windows=2,
    )

    records = []
    for _ in range(max_windows):
        status = agent.step_once()
        obs = status["last_observation"]
        det = status["last_detection"]
        rsn = status["last_reasoning"]
        act = status["last_action"]

        records.append({
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "phase": phase_name,
            "window": status["window"],
            "state": status["state"],
            "latency_ms": round(obs["latency_ms"], 2),
            "colocated_aggressors": obs["colocated_aggressors"],
            "cpu_score": det["resource_scores"]["CPU"],
            "memory_score": det["resource_scores"]["MEMORY"],
            "disk_score": det["resource_scores"]["DISK_IO"],
            "network_score": det["resource_scores"]["NETWORK"],
            "primary_resource": det["primary_resource"],
            "mitigation_strategy": act["strategy"] if act else "NONE",
            "escalation_level": act["level"] if act else 0,
            "reasoning_summary": rsn["summary"],
        })

        if stop_on_recover and status["state"] == "RECOVERED":
            break

    return records


def main():
    out_csv = ROOT / "results" / "live_multi_resource_experiment.csv"
    all_rows = []

    print("Resetting aggressor deployments...")
    reset_deployments()

    try:
        print("\n=== PHASE 1: LIVE BASELINE ===")
        all_rows.extend(
            run_phase("baseline", "http://localhost:8000/work/all", max_windows=2, stop_on_recover=False)
        )

        print("\n=== PHASE 2: LIVE CPU INTERFERENCE ===")
        kubectl("scale", "deployment/iarm-cpu-aggressor", "-n", NAMESPACE, "--replicas=18")
        kubectl("rollout", "status", "deployment/iarm-cpu-aggressor", "-n", NAMESPACE, "--timeout=120s")
        all_rows.extend(
            run_phase("cpu_interference", "http://localhost:8000/work?iterations=1000000", max_windows=10, slo_ms=110.0)
        )
        kubectl("scale", "deployment/iarm-cpu-aggressor", "-n", NAMESPACE, "--replicas=0")
        time.sleep(3)

        print("\n=== PHASE 3: LIVE NETWORK INTERFERENCE (WITH FALLBACK ESCALATION) ===")
        kubectl("scale", "deployment/iarm-network-aggressor", "-n", NAMESPACE, "--replicas=14")
        kubectl("rollout", "status", "deployment/iarm-network-aggressor", "-n", NAMESPACE, "--timeout=120s")
        all_rows.extend(
            run_phase("network_interference", "http://localhost:8000/work/network?size_kb=8192", max_windows=10, slo_ms=100.0)
        )
    finally:
        print("\nCleaning up aggressor deployments...")
        reset_deployments()

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(all_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"\nSaved live multi-resource experiment to: {out_csv}")


if __name__ == "__main__":
    main()
