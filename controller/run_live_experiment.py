"""
Live Kind Kubernetes Multi-Resource Experiment Runner.
Runs IARMAgent against the real ShopPulse 4-microservice + 4-Postgres-DB
Kubernetes deployment for Baseline, Ledger CPU Analytics, and Ledger Network
Sync (including fallback escalation), and saves results/live_multi_resource_experiment.csv.
"""

import csv
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

CONTROLLER_DIR = Path(__file__).resolve().parent
ROOT = CONTROLLER_DIR.parent
sys.path.insert(0, str(CONTROLLER_DIR))

from agent import IARMAgent
from detector import MultiResourceInterferenceDetector
from live_monitor import NAMESPACE, collect_multi_resource_observation
from mitigator import MitigationPlanner
from reasoner import InterferenceReasoner
from traffic_generator import ContinuousTrafficGenerator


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


def reset_ledger():
    try:
        req = urllib.request.Request("http://localhost:8000/api/ledger/jobs/stop", method="POST")
        with urllib.request.urlopen(req, timeout=3) as resp:
            resp.read()
    except Exception:
        pass
    kubectl("scale", "deployment/ledger-analytics-service", "-n", NAMESPACE, "--replicas=1")
    kubectl(
        "patch", "deployment", "ledger-analytics-service", "-n", NAMESPACE,
        "--type=strategic",
        "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"},"containers":[{"name":"ledger-analytics-service","resources":{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"cpu":"16000m","memory":"900Mi"}}}]}}}}',
    )
    kubectl("rollout", "status", "deployment/ledger-analytics-service", "-n", NAMESPACE, "--timeout=90s")
    time.sleep(2)


def start_ledger_job(mode, workers):
    req = urllib.request.Request(
        f"http://localhost:8000/api/ledger/jobs/start?mode={mode}&workers={workers}",
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.read().decode()


def run_phase(phase_name, victim_url, max_windows, stop_on_recover=True, slo_ms=140.0):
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

    print("Resetting ledger-analytics-service to idle...")
    reset_ledger()
    traffic = ContinuousTrafficGenerator(workers=6, think_time_sec=0.15)
    traffic.start()

    try:
        print("\n=== PHASE 1: LIVE BASELINE (4 MICROSERVICES + 4 POSTGRES DBs) ===")
        all_rows.extend(
            run_phase("baseline", "http://localhost:8000/api/products?limit=500", max_windows=2, stop_on_recover=False)
        )

        print("\n=== PHASE 2: LIVE LEDGER SALES ANALYTICS (CPU CONTENTION) ===")
        start_ledger_job("cpu", 24)
        all_rows.extend(
            run_phase("ledger_cpu_analytics", "http://localhost:8000/api/products?limit=500", max_windows=10, slo_ms=75.0)
        )
        reset_ledger()

        print("\n=== PHASE 3: LIVE LEDGER FEED SYNC (NETWORK + FALLBACK ESCALATION) ===")
        start_ledger_job("network", 8)
        all_rows.extend(
            run_phase("ledger_network_sync", "http://localhost:8000/work/network?size_kb=8192", max_windows=10, slo_ms=95.0)
        )
    finally:
        traffic.stop()
        print("\nResetting ledger-analytics-service...")
        reset_ledger()

    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(all_rows[0].keys()))
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"\nSaved live multi-resource experiment to: {out_csv}")


if __name__ == "__main__":
    main()
