"""
FastAPI Backend + Interactive Web Dashboard for IARM (ShopPulse E-Commerce Edition).
Connects the browser UI directly to:
  - ShopPulse E-Commerce Victim Service (Catalog, Checkout, Order History, SQLite DB)
  - Continuous Concurrent User Traffic Generator (Live RPS, P50/P95 Latency, Orders)
  - Single Hybrid MAPE-K Agent (Detector, Reasoner, 3-Level Mitigation & Escalation)
  - Live Kubernetes kubectl orchestration (and Simulation Mode fallback)

Run with:
    python controller/dashboard.py
Then open:
    http://127.0.0.1:8090
"""

from collections import deque
from contextlib import asynccontextmanager
import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
import uvicorn

CONTROLLER_DIR = Path(__file__).resolve().parent
ROOT = CONTROLLER_DIR.parent
sys.path.insert(0, str(CONTROLLER_DIR))

from agent import IARMAgent
from detector import MultiResourceInterferenceDetector
from evaluate_multi_resource import SimCluster
from live_monitor import NAMESPACE, MULTI_VICTIM_URL, collect_multi_resource_observation, get_victim_service_name
from mitigator import MitigationPlanner
from reasoner import InterferenceReasoner
from traffic_generator import ContinuousTrafficGenerator


DASHBOARD_PORT = int(os.getenv("IARM_DASHBOARD_PORT", "8090"))
VICTIM_DEFAULT_URL = MULTI_VICTIM_URL


class DashboardController:
    """Manages Live Kubernetes or Simulation IARMAgent + Continuous User Traffic."""

    def __init__(self):
        self.lock = threading.RLock()
        self.mode = "live"  # "live" | "simulate"
        self.victim_url = VICTIM_DEFAULT_URL
        self.sim_cluster = None
        self.sim_requests = 0
        self.sim_orders = 0
        self.sim_traffic = {
            "running": False,
            "workers": 6,
            "rps": 0.0,
            "p50_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
            "error_rate_percent": 0.0,
            "total_requests": 0,
            "total_orders": 0,
            "endpoint_mix": {"browse": 0, "orders": 0, "checkout": 0},
        }
        self.history = deque(maxlen=40)
        self._last_traffic_sample_ts = 0.0
        self.port_forward_proc = None
        self.busy_action = None
        self.last_trigger_message = "Ready"
        self.auto_spike_timer = None
        self.aggressor_config = {"mode": "idle", "workers": 8, "records": 25000, "replicas": 1}
        self.stage_metrics = {"before": None, "during": None, "after": None}
        self.initial_ledger_k8s = None
        self.passive_lock = threading.Lock()
        self.passive_obs = None
        self.passive_det = None
        self.passive_rsn = None
        self.passive_det_eval = MultiResourceInterferenceDetector(
            latency_slo_ms=120.0,
            consecutive_windows=2,
        )
        self.traffic_gen = ContinuousTrafficGenerator(
            base_url="http://localhost:8000",
            workers=4,
            think_time_sec=0.35,
        )
        self.agent = self._build_live_agent()

    def _build_live_agent(self, slo_ms=120.0):
        return IARMAgent(
            detector=MultiResourceInterferenceDetector(
                latency_slo_ms=slo_ms,
                consecutive_windows=2,
            ),
            reasoner=InterferenceReasoner(),
            mitigator=MitigationPlanner(),
            observation_fn=self._collect_live_with_traffic,
            verify_grace_windows=2,
        )

    def _collect_live_with_traffic(self):
        obs = collect_multi_resource_observation(self.victim_url)
        snap = self.traffic_gen.snapshot()
        # Use storefront catalog browse latency when background traffic is running
        browse_lat = snap.get("browse_p95_ms") or 0.0
        if snap["running"] and browse_lat > 0:
            obs["latency_ms"] = max(obs["latency_ms"], browse_lat)
        return self._record_obs(obs)

    def _build_sim_agent(self, tags, slo_ms=120.0):
        self.sim_cluster = SimCluster(tags)
        self.sim_requests = 0
        self.sim_orders = 0
        return IARMAgent(
            detector=MultiResourceInterferenceDetector(
                latency_slo_ms=slo_ms,
                consecutive_windows=3,
            ),
            reasoner=InterferenceReasoner(),
            mitigator=MitigationPlanner(executor=self.sim_cluster),
            observation_fn=self._collect_sim_with_traffic,
            verify_grace_windows=2,
        )

    def _collect_sim_with_traffic(self):
        obs = self.sim_cluster.observe()
        lat = obs["latency_ms"]
        # Realistic throughput drops as latency rises
        rps = round(max(4.5, min(32.0, 1400.0 / max(45.0, lat))), 1)
        new_reqs = int(rps * 2)
        new_orders = max(1, int(new_reqs * 0.15))
        self.sim_requests += new_reqs
        self.sim_orders += new_orders
        self.sim_traffic = {
            "running": True,
            "workers": 6,
            "rps": rps,
            "p50_latency_ms": round(lat * 0.78, 2),
            "p95_latency_ms": round(lat, 2),
            "error_rate_percent": 0.0 if lat < 300 else round((lat - 300) / 100.0, 2),
            "total_requests": self.sim_requests,
            "total_orders": self.sim_orders,
            "endpoint_mix": {
                "browse": int(self.sim_requests * 0.60),
                "orders": int(self.sim_requests * 0.25),
                "checkout": self.sim_orders,
            },
        }
        return self._record_obs(obs)

    def _record_obs(self, obs):
        self.history.append({
            "time": time.strftime("%H:%M:%S"),
            "latency_ms": round(obs["latency_ms"], 2),
        })
        self._update_stage_snapshots(obs)
        return obs

    def _update_stage_snapshots(self, obs):
        slo = self.agent.detector.latency_slo_ms
        lat = round(float(obs.get("latency_ms", 0.0)), 1)
        cpu = round(float(obs.get("cpu", {}).get("aggressor_cpu_percent", 0.0)), 1)
        mem = round(float(obs.get("memory", {}).get("aggressor_memory_ratio", 0.0)), 2)
        disk = round(float(obs.get("disk", {}).get("aggressor_disk_mb_s", 0.0)), 1)
        net = round(float(obs.get("network", {}).get("aggressor_net_mb_s", 0.0)), 1)
        snap = {
            "latency_ms": lat,
            "cpu_pct": cpu,
            "cpu_psi": round(float(obs.get("cpu", {}).get("pressure_avg10", 0.0)), 2),
            "mem_ratio": mem,
            "disk_mb_s": disk,
            "net_mb_s": net,
            "shoppers": int(self.traffic_gen.workers if self.mode == "live" else self.sim_traffic.get("workers", 4)),
            "rps": round(float(self.traffic_gen.snapshot().get("rps", 0.0)), 1),
            "state": self.agent.state,
            "job_mode": self.aggressor_config.get("mode", "idle"),
            "colocated": bool(obs.get("colocated", False)),
            "victim_node": obs.get("victim_node", "iarm-worker2"),
        }
        is_idle = self.aggressor_config.get("mode", "idle") == "idle"
        mitigated = self.agent.mitigation_applied or self.agent.last_action is not None

        if is_idle and not mitigated and lat <= slo:
            self.stage_metrics["before"] = snap
        elif not is_idle and lat > slo and not self.agent.mitigation_applied:
            prev = self.stage_metrics.get("during")
            if prev is None or lat >= prev["latency_ms"]:
                self.stage_metrics["during"] = snap
        elif self.agent.state == "RECOVERED" or (mitigated and lat <= slo):
            self.stage_metrics["after"] = snap

    def is_port_open(self, port=8000):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.4)
            return s.connect_ex(("127.0.0.1", port)) == 0

    def is_gateway_healthy(self):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8000/health", timeout=0.6) as resp:
                return resp.status == 200
        except Exception:
            return False

    def ensure_port_forward(self):
        if self.is_gateway_healthy():
            return {"status": "already_active", "port": 8000}

        self.stop_port_forward()

        creationflags = 0
        if os.name == "nt":
            creationflags = subprocess.CREATE_NO_WINDOW

        svc_target = get_victim_service_name()
        self.port_forward_proc = subprocess.Popen(
            ["kubectl", "port-forward", svc_target, "8000:8000", "-n", NAMESPACE],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        for _ in range(20):
            if self.is_gateway_healthy():
                return {"status": "started", "port": 8000}
            time.sleep(0.3)
        raise RuntimeError("Timed out waiting for kubectl port-forward on port 8000.")

    def stop_port_forward(self):
        if self.port_forward_proc and self.port_forward_proc.poll() is None:
            self.port_forward_proc.terminate()
            self.port_forward_proc = None

    def get_k8s_deployments(self):
        try:
            res = subprocess.run(
                ["kubectl", "get", "deployments", "-n", NAMESPACE, "-o", "json"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if res.returncode != 0:
                return {"available": False, "error": res.stderr.strip(), "items": []}
            data = json.loads(res.stdout)

            # Verify actual scheduled pod.spec.nodeName & pod.status.phase from live pods
            pod_map = {}
            pods_res = subprocess.run(
                ["kubectl", "get", "pods", "-n", NAMESPACE, "-o", "json"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if pods_res.returncode == 0:
                pods_data = json.loads(pods_res.stdout)
                for p in pods_data.get("items", []):
                    labels = p.get("metadata", {}).get("labels", {})
                    app_name = labels.get("app")
                    if not app_name:
                        continue
                    phase = p.get("status", {}).get("phase", "Unknown")
                    node_name = p.get("spec", {}).get("nodeName") or "Pending"
                    prev = pod_map.get(app_name)
                    # Prefer Running pod if rollout has terminating + running pod
                    if prev is None or phase == "Running":
                        pod_map[app_name] = {"pod_node": node_name, "pod_phase": phase}

            items = []
            for d in data.get("items", []):
                pod_spec = d.get("spec", {}).get("template", {}).get("spec", {})
                node_sel = pod_spec.get("nodeSelector", {})
                containers = pod_spec.get("containers", [{}])
                res_cfg = containers[0].get("resources", {}) if containers else {}
                req_cfg = res_cfg.get("requests", {})
                lim_cfg = res_cfg.get("limits", {})
                name = d["metadata"]["name"]
                role = (
                    "AGGRESSOR (Batch)"
                    if name == "ledger-analytics-service"
                    else ("POSTGRES DB" if name.endswith("-db") else "VICTIM (Storefront)")
                )
                live_pod = pod_map.get(name, {})
                entry = {
                    "name": name,
                    "role": role,
                    "desired": d.get("spec", {}).get("replicas", 0),
                    "ready": d.get("status", {}).get("readyReplicas", 0),
                    "nodeSelector": node_sel,
                    "pod_node": live_pod.get("pod_node", "-"),
                    "pod_phase": live_pod.get("pod_phase", "-"),
                    "cpu_request": req_cfg.get("cpu", "-"),
                    "cpu_limit": lim_cfg.get("cpu", "-"),
                    "mem_limit": lim_cfg.get("memory", "-"),
                }
                if name == "ledger-analytics-service" and self.initial_ledger_k8s is None:
                    self.initial_ledger_k8s = {
                        "cpu_limit": entry["cpu_limit"],
                        "mem_limit": entry["mem_limit"],
                        "node": live_pod.get("pod_node") or node_sel.get("iarm.dev/worker", "two"),
                    }
                items.append(entry)
            return {"available": True, "items": items}
        except Exception as exc:
            return {"available": False, "error": str(exc), "items": []}

    def start_agent(self, mode="live"):
        with self.lock:
            if self.mode == mode and self.agent.running:
                self.last_trigger_message = "Live K8s Agent already monitoring current workload."
                return self.status()

            auto_mit = getattr(self.agent, "auto_mitigate", True)
            current_slo = float(getattr(self.agent.detector, "latency_slo_ms", 120.0))
            prior_events = list(self.agent.events) if mode == self.mode else []
            prior_streak = self.passive_det_eval.positive_streak if mode == "live" else 0
            if self.agent.running:
                self.agent.stop()
                time.sleep(0.2)

            prev_mode = self.mode
            self.mode = mode
            if mode == "simulate":
                self.traffic_gen.stop()
                self.history.clear()
                self.agent = self._build_sim_agent([], slo_ms=current_slo)
                self.agent.auto_mitigate = auto_mit
                self.last_trigger_message = "Simulation agent started (Baseline)"
            else:
                self.ensure_port_forward()
                if prev_mode != "live":
                    self.history.clear()
                if not self.victim_url:
                    self.victim_url = VICTIM_DEFAULT_URL
                self.agent = self._build_live_agent(slo_ms=current_slo)
                self.agent.auto_mitigate = auto_mit
                for ev in prior_events:
                    self.agent.events.append(ev)
                self.last_trigger_message = (
                    f"Live K8s Agent protecting active workload (SLO={current_slo:.0f} ms)."
                )

            self.agent.start(require_live_pods=False)
            if mode == "live" and prior_streak > 0:
                self.agent.detector.positive_streak = prior_streak
            return self.status()

    def start_traffic(self, workers: int = 8, slo_ms: float = None):
        count = max(1, min(int(workers), 25))
        with self.lock:
            if slo_ms is not None:
                self.agent.detector.latency_slo_ms = max(60.0, min(float(slo_ms), 500.0))
            if self.mode == "live":
                self.ensure_port_forward()
                self.traffic_gen.set_workers(count)
            else:
                self.sim_traffic["running"] = True
                self.sim_traffic["workers"] = count
            self.last_trigger_message = f"Customer traffic active: {count} concurrent shoppers on Storefront."
            return self.status()

    def stop_traffic(self):
        with self.lock:
            self.traffic_gen.stop()
            self.sim_traffic["running"] = False
            self.last_trigger_message = "Background customer traffic stopped (Real Browser clicks still active)."
            return self.status()

    def stop_agent(self):
        with self.lock:
            self.agent.stop()
            self.last_trigger_message = "Agent stopped (Customer Traffic unchanged)."
            return self.status()

    def _run_kubectl(self, *args):
        res = subprocess.run(
            ["kubectl", *args],
            capture_output=True,
            text=True,
            timeout=120,
        )
        if res.returncode != 0:
            raise RuntimeError(res.stderr.strip() or "kubectl failed")
        return res.stdout.strip()

    def _reset_live_cluster(self):
        try:
            req = urllib.request.Request("http://localhost:8000/api/ledger/jobs/stop", method="POST")
            with urllib.request.urlopen(req, timeout=3) as resp:
                resp.read()
        except Exception:
            pass
        self._run_kubectl(
            "scale", "deployment/ledger-analytics-service", "-n", NAMESPACE, "--replicas=1"
        )
        self._run_kubectl(
            "patch", "deployment", "ledger-analytics-service", "-n", NAMESPACE,
            "--type=strategic",
            "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"},"containers":[{"name":"ledger-analytics-service","resources":{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"cpu":"16000m","memory":"900Mi"}}}]}}}}',
        )
        self._run_kubectl(
            "rollout", "status", "deployment/ledger-analytics-service", "-n", NAMESPACE, "--timeout=90s"
        )

    def trigger_scenario(self, name):
        name = name.lower()
        valid = {"cpu", "memory", "disk", "network", "multi", "escalate", "reset"}
        if name not in valid:
            raise ValueError(f"Unknown scenario '{name}'. Valid: {sorted(valid)}")

        if self.mode == "simulate":
            with self.lock:
                if self.agent.running:
                    self.agent.stop()
                    time.sleep(0.2)
                tag_map = {
                    "reset": [],
                    "cpu": ["cpu"],
                    "memory": ["memory"],
                    "disk": ["disk"],
                    "network": ["network"],
                    "multi": ["cpu", "disk"],
                    "escalate": ["disk", "escalate"],
                }
                self.history.clear()
                self.agent = self._build_sim_agent(tag_map[name])
                self.agent.start(require_live_pods=False)
                self.last_trigger_message = f"Simulation triggered: {name.upper()}"
                return self.status()

        def _bg():
            try:
                with self.lock:
                    self.busy_action = f"Triggering Ledger Analytics job: {name}..."
                if name == "reset":
                    self._reset_live_cluster()
                    self.victim_url = VICTIM_DEFAULT_URL
                    self.last_trigger_message = "Ledger Analytics reset to idle (1/1 Running)."
                    return

                self._reset_live_cluster()
                job_map = {
                    "cpu": ("cpu", 24, VICTIM_DEFAULT_URL, 120.0),
                    "memory": ("memory", 3, VICTIM_DEFAULT_URL, 120.0),
                    "disk": ("disk", 4, VICTIM_DEFAULT_URL, 120.0),
                    "network": ("network", 8, "http://localhost:8000/work/network?size_kb=8192", 120.0),
                    "multi": ("multi", 16, VICTIM_DEFAULT_URL, 120.0),
                    "escalate": ("network", 8, "http://localhost:8000/work/network?size_kb=8192", 120.0),
                }
                mode, workers, v_url, slo = job_map[name]
                self.victim_url = v_url
                self.agent.detector.latency_slo_ms = slo
                self.agent.detector.positive_streak = 0
                self.agent.mitigator.reset()
                with self.agent.lock:
                    self.agent.mitigation_applied = False
                    self.agent.windows_since_mitigation = 0

                req = urllib.request.Request(
                    f"http://localhost:8000/api/ledger/jobs/start?mode={mode}&workers={workers}",
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=8) as resp:
                    resp.read()
                self.last_trigger_message = f"Ledger Analytics running '{mode}' job ({workers} workers)."
            except Exception as exc:
                self.last_trigger_message = f"Scenario error: {exc}"
            finally:
                with self.lock:
                    self.busy_action = None

        threading.Thread(target=_bg, daemon=True).start()
        return {"accepted": True, "scenario": name, **self.status()}

    def schedule_unpredictable_spike(self):
        with self.lock:
            if self.auto_spike_timer is not None:
                self.auto_spike_timer.cancel()
            delay_sec = random.randint(10, 18)
            choices = ["cpu", "network"] if self.mode == "live" else ["cpu", "memory", "disk", "network"]
            chosen = random.choice(choices)

            def _fire():
                try:
                    self.trigger_scenario(chosen)
                except Exception:
                    pass

            self.auto_spike_timer = threading.Timer(delay_sec, _fire)
            self.auto_spike_timer.daemon = True
            self.auto_spike_timer.start()
            self.last_trigger_message = (
                f"Unpredictable background batch scheduled in {10}-{18}s (hidden workload)..."
            )
            return self.status()

    def _get_gateway_summary(self):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8000/api/summary", timeout=0.5) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            return None

    def _get_ledger_job_status(self):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8000/api/ledger/jobs/status", timeout=0.5) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception:
            return {"active_mode": self.aggressor_config.get("mode", "idle"), "alive_workers": 0, "records_target": self.aggressor_config.get("records", 0), "records_processed": 0, "elapsed_seconds": 0.0}

    def _get_ledger_total_count(self):
        try:
            with urllib.request.urlopen("http://127.0.0.1:8000/api/ledger?limit=1", timeout=0.5) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return data.get("total_count", data.get("count", 0))
        except Exception:
            return None

    def sample_passive_telemetry(self):
        if self.mode != "live" or self.agent.running or not self.is_gateway_healthy():
            return
        try:
            obs = collect_multi_resource_observation(self.victim_url)
            snap = self.traffic_gen.snapshot()
            browse_lat = snap.get("browse_p95_ms") or 0.0
            if snap["running"] and browse_lat > 0:
                obs["latency_ms"] = max(obs["latency_ms"], browse_lat)
            self.passive_det_eval.latency_slo_ms = self.agent.detector.latency_slo_ms
            det = self.passive_det_eval.evaluate(obs)
            rsn = self.agent.reasoner.reason(obs, det, latency_slo_ms=self.agent.detector.latency_slo_ms)
            with self.passive_lock:
                self.passive_obs = obs
                self.passive_det = det
                self.passive_rsn = rsn
            self._record_obs(obs)
        except Exception:
            pass

    def configure_users(self, workers: int, slo_ms: float = None):
        count = max(0, min(int(workers), 25))
        with self.lock:
            if slo_ms is not None:
                self.agent.detector.latency_slo_ms = max(60.0, min(float(slo_ms), 500.0))
            if self.mode == "live":
                self.traffic_gen.set_workers(count)
            else:
                self.sim_traffic["workers"] = count
            self.last_trigger_message = (
                f"Configured concurrent users = {count} ({'Real Browser Only' if count == 0 else 'Live Load'}), "
                f"SLO = {self.agent.detector.latency_slo_ms:.0f} ms."
            )
            return self.status()

    def configure_agent(self, auto_mitigate: bool):
        with self.lock:
            self.agent.auto_mitigate = bool(auto_mitigate)
            state_label = "AUTO-MITIGATE ON" if auto_mitigate else "MONITOR ONLY (Auto-Mitigate OFF)"
            self.agent.log(f"Agent policy switched to {state_label}", "POLICY_UPDATED")
            self.last_trigger_message = f"Agent mode: {state_label}"
            return self.status()

    def configure_aggressor(self, mode: str, workers: int = 8, records: int = 25000, replicas: int = 1):
        mode = mode.lower()
        valid = {"idle", "cpu", "memory", "disk", "network", "multi"}
        if mode not in valid:
            raise ValueError(f"Unknown mode '{mode}'. Valid: {sorted(valid)}")
        workers = max(1, min(int(workers), 24))
        records = max(1000, min(int(records), 100000))
        replicas = max(1, min(int(replicas), 4))
        self.aggressor_config = {"mode": mode, "workers": workers, "records": records, "replicas": replicas}

        if self.mode == "simulate":
            return self.trigger_scenario("reset" if mode == "idle" else mode)

        def _bg():
            try:
                with self.lock:
                    self.busy_action = f"Starting Ledger {mode.upper()} batch ({records:,} records, {workers} workers)..."
                if mode == "idle":
                    self._reset_live_cluster()
                    self.victim_url = VICTIM_DEFAULT_URL
                    self.agent.detector.positive_streak = 0
                    self.passive_det_eval.positive_streak = 0
                    self.agent.mitigator.reset()
                    with self.agent.lock:
                        self.agent.mitigation_applied = False
                        self.agent.windows_since_mitigation = 0
                        self.agent.last_action = None
                        self.agent.active_culprit_reasoning = None
                        if self.agent.running:
                            self.agent.state = "MONITORING"
                    self.last_trigger_message = "Ledger Analytics reset to Idle (1/1 on iarm-worker2, 16000m limit)."
                    return

                try:
                    req_stop = urllib.request.Request("http://localhost:8000/api/ledger/jobs/stop", method="POST")
                    with urllib.request.urlopen(req_stop, timeout=3) as resp:
                        resp.read()
                except Exception:
                    pass

                self._run_kubectl(
                    "scale", "deployment/ledger-analytics-service", "-n", NAMESPACE, f"--replicas={replicas}"
                )
                self._run_kubectl(
                    "patch", "deployment", "ledger-analytics-service", "-n", NAMESPACE,
                    "--type=strategic",
                    "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"},"containers":[{"name":"ledger-analytics-service","resources":{"requests":{"cpu":"100m","memory":"128Mi"},"limits":{"cpu":"16000m","memory":"900Mi"}}}]}}}}',
                )
                self._run_kubectl(
                    "rollout", "status", "deployment/ledger-analytics-service", "-n", NAMESPACE, "--timeout=90s"
                )

                self.victim_url = (
                    "http://localhost:8000/work/network?size_kb=8192"
                    if mode == "network"
                    else VICTIM_DEFAULT_URL
                )
                self.agent.detector.positive_streak = 0
                self.agent.mitigator.reset()
                with self.agent.lock:
                    self.agent.mitigation_applied = False
                    self.agent.windows_since_mitigation = 0

                req = urllib.request.Request(
                    f"http://localhost:8000/api/ledger/jobs/start?mode={mode}&workers={workers}&records={records}",
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=8) as resp:
                    resp.read()
                self.last_trigger_message = (
                    f"Ledger processing '{mode}' job ({records:,} records, {workers} workers, {replicas} pod(s))."
                )
            except Exception as exc:
                self.last_trigger_message = f"Ledger batch error: {exc}"
            finally:
                with self.lock:
                    self.busy_action = None

        threading.Thread(target=_bg, daemon=True).start()
        return {"accepted": True, **self.status()}

    def reset_stage_metrics(self):
        self.stage_metrics = {"before": None, "during": None, "after": None}
        return self.status()

    def status(self):
        agent_status = self.agent.status()
        if self.mode == "live":
            traffic = self.traffic_gen.snapshot()
            gw = self._get_gateway_summary()
            if gw:
                traffic["rps"] = max(traffic.get("rps", 0.0), gw.get("rps", 0.0))
                traffic["total_requests"] = gw.get("total_requests", traffic.get("total_requests", 0))
                traffic["total_orders"] = gw.get("total_orders", traffic.get("total_orders", 0))
                if not traffic.get("running") and gw.get("p95_latency_ms", 0) > 0:
                    traffic["p50_latency_ms"] = gw.get("p50_latency_ms", 0.0)
                    traffic["p95_latency_ms"] = gw.get("p95_latency_ms", 0.0)
            chart_lat = float(traffic.get("browse_p95_ms") or traffic.get("p95_latency_ms") or 0.0)
            if not self.agent.running and chart_lat > 0:
                now_ts = time.time()
                if now_ts - self._last_traffic_sample_ts >= 1.5:
                    self._last_traffic_sample_ts = now_ts
                    self.history.append({
                        "time": time.strftime("%H:%M:%S"),
                        "latency_ms": round(chart_lat, 2),
                    })
            ledger_job = self._get_ledger_job_status()
            ledger_total_count = self._get_ledger_total_count()
        else:
            traffic = dict(self.sim_traffic)
            ledger_job = {"active_mode": self.aggressor_config.get("mode", "idle"), "alive_workers": 0, "records_target": self.aggressor_config.get("records", 0), "records_processed": 0, "elapsed_seconds": 0.0}
            ledger_total_count = None
        with self.passive_lock:
            passive_telemetry = {
                "observation": self.passive_obs,
                "detection": self.passive_det,
                "reasoning": self.passive_rsn,
            }
        return {
            "mode": self.mode,
            "victim_url": self.victim_url,
            "port_forward_active": self.is_gateway_healthy(),
            "busy_action": self.busy_action,
            "last_trigger_message": self.last_trigger_message,
            "slo_ms": self.agent.detector.latency_slo_ms,
            "aggressor_config": dict(self.aggressor_config),
            "ledger_job": ledger_job,
            "ledger_total_count": ledger_total_count,
            "initial_ledger_k8s": self.initial_ledger_k8s,
            "stage_metrics": dict(self.stage_metrics),
            "traffic": traffic,
            "agent": agent_status,
            "telemetry": passive_telemetry,
            "events": self.agent.get_events()[-20:][::-1],
            "history": list(self.history),
            "deployments": self.get_k8s_deployments() if self.mode == "live" else {"available": False, "items": []},
        }


controller = DashboardController()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    pf_stop = threading.Event()

    def _auto_pf_watchdog():
        while not pf_stop.is_set():
            if controller.mode == "live":
                try:
                    controller.ensure_port_forward()
                except Exception:
                    pass
            pf_stop.wait(4.0)

    def _passive_telemetry_loop():
        while not pf_stop.is_set():
            if controller.mode == "live" and not controller.agent.running:
                controller.sample_passive_telemetry()
            pf_stop.wait(2.0)

    threading.Thread(target=_auto_pf_watchdog, daemon=True).start()
    threading.Thread(target=_passive_telemetry_loop, daemon=True).start()
    yield
    pf_stop.set()
    controller.traffic_gen.stop()
    controller.agent.stop()
    controller.stop_port_forward()


app = FastAPI(
    title="IARM | ShopPulse E-Commerce Autonomous Resource Manager",
    description="Real-time E-Commerce workload traffic + Kubernetes interference detection, reasoning, and mitigation.",
    version="3.0.0",
    lifespan=lifespan,
)


@app.get("/", response_class=HTMLResponse)
def index():
    return DASHBOARD_HTML


@app.get("/api/status")
def api_status():
    return controller.status()


@app.post("/api/agent/start")
def api_agent_start(mode: str = "live"):
    if mode not in ("live", "simulate"):
        raise HTTPException(status_code=400, detail="mode must be 'live' or 'simulate'")
    try:
        return controller.start_agent(mode=mode)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/agent/stop")
def api_agent_stop():
    return controller.stop_agent()


@app.post("/api/port-forward/start")
def api_port_forward_start():
    try:
        return controller.ensure_port_forward()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/scenario/{name}")
def api_trigger_scenario(name: str):
    try:
        return controller.trigger_scenario(name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/auto-spike")
def api_auto_spike():
    return controller.schedule_unpredictable_spike()


@app.post("/api/config/users")
def api_config_users(workers: int = 0, slo_ms: float = 120.0):
    return controller.configure_users(workers=workers, slo_ms=slo_ms)


@app.post("/api/traffic/start")
def api_traffic_start(workers: int = 8, slo_ms: float = 120.0):
    return controller.start_traffic(workers=workers, slo_ms=slo_ms)


@app.post("/api/traffic/stop")
def api_traffic_stop():
    return controller.stop_traffic()


@app.post("/api/config/agent")
def api_config_agent(auto_mitigate: bool = True):
    return controller.configure_agent(auto_mitigate=auto_mitigate)


@app.post("/api/config/aggressor")
def api_config_aggressor(mode: str = "idle", workers: int = 8, records: int = 25000, replicas: int = 1):
    try:
        return controller.configure_aggressor(mode=mode, workers=workers, records=records, replicas=replicas)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/metrics/reset-stages")
def api_reset_stages():
    return controller.reset_stage_metrics()


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>IARM | ShopPulse E-Commerce Resource Agent</title>
<style>
  :root {
    --bg: #0b1020;
    --panel: #131b31;
    --panel-2: #192340;
    --border: #27355d;
    --text: #e6ecff;
    --muted: #93a3c8;
    --accent: #4f8cff;
    --ok: #22c55e;
    --warn: #f59e0b;
    --danger: #ef4444;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Segoe UI', system-ui, sans-serif; }
  body { background: var(--bg); color: var(--text); padding: 16px 20px; }
  .header {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 12px; padding: 14px 18px; background: linear-gradient(135deg, #152040, #0f172e);
    border: 1px solid var(--border); border-radius: 14px; margin-bottom: 12px;
  }
  .title h1 { font-size: 19px; font-weight: 700; }
  .title p { font-size: 12.5px; color: var(--muted); margin-top: 3px; }
  .badges { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  .badge {
    display: inline-block; white-space: nowrap;
    padding: 5px 10px; border-radius: 999px; font-size: 11.5px; font-weight: 600;
    background: var(--panel-2); border: 1px solid var(--border);
  }
  .badge.ok { border-color: var(--ok); color: var(--ok); background: rgba(34,197,94,0.12); }
  .badge.danger { border-color: var(--danger); color: #ff7b7b; background: rgba(239,68,68,0.14); }
  .badge.warn { border-color: var(--warn); color: #fbbf24; background: rgba(245,158,11,0.12); }
  .traffic-bar {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 10px;
    padding: 12px 16px; background: #101933; border: 1px solid var(--border);
    border-radius: 12px; margin-bottom: 12px;
  }
  .t-item strong { display: block; font-size: 16px; color: #38bdf8; margin-top: 2px; }
  .t-item span { font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.6px; }
  .controls {
    display: flex; flex-wrap: wrap; gap: 8px; align-items: center;
    padding: 12px 14px; background: var(--panel); border: 1px solid var(--border);
    border-radius: 12px; margin-bottom: 14px;
  }
  .group-label { font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.8px; margin-right: 4px; }
  button, a.btn-link {
    cursor: pointer; border: 1px solid var(--border); background: var(--panel-2);
    color: var(--text); padding: 7px 12px; border-radius: 8px; font-size: 12px; font-weight: 600;
    text-decoration: none; transition: all 0.15s ease;
  }
  button:hover, a.btn-link:hover { border-color: var(--accent); transform: translateY(-1px); }
  button.primary { background: var(--accent); border-color: var(--accent); color: #fff; }
  button.danger { background: rgba(239,68,68,0.18); border-color: var(--danger); color: #fca5a5; }
  button.ok { background: rgba(34,197,94,0.18); border-color: var(--ok); color: #86efac; }
  .divider { width: 1px; height: 22px; background: var(--border); margin: 0 4px; }
  .grid-4 { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 14px; }
  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }
  .card.hot { border-color: var(--danger); box-shadow: 0 0 0 1px rgba(239,68,68,0.35); }
  .res-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 5px; }
  .res-name { font-size: 14px; font-weight: 700; }
  .res-score { font-size: 13px; font-weight: 700; color: var(--accent); }
  .card.hot .res-score { color: #ff7b7b; }
  .res-sub { font-size: 11.5px; color: var(--muted); min-height: 30px; margin-bottom: 8px; }
  .bar-bg { width: 100%; height: 8px; background: #0d1326; border-radius: 99px; overflow: hidden; margin-bottom: 8px; }
  .bar-fill { height: 100%; width: 0%; background: var(--accent); transition: width 0.3s ease; }
  .card.hot .bar-fill { background: var(--danger); }
  .res-metric { font-size: 12px; color: var(--text); }
  .grid-2 { display: grid; grid-template-columns: 1.2fr 1fr; gap: 14px; margin-bottom: 14px; }
  @media (max-width: 960px) { .grid-2 { grid-template-columns: 1fr; } }
  .section-title { font-size: 14px; font-weight: 700; margin-bottom: 10px; display: flex; flex-wrap: wrap; gap: 6px; justify-content: space-between; align-items: center; }
  .chart-box { background: #0c1224; border: 1px solid var(--border); border-radius: 10px; padding: 10px; height: 205px; }
  .reason-box {
    background: #0d1428; border-left: 4px solid var(--accent); padding: 11px 13px;
    border-radius: 8px; font-size: 12.5px; line-height: 1.45; margin-bottom: 10px;
  }
  .reason-box.alert { border-left-color: var(--danger); background: rgba(239,68,68,0.08); }
  .ladder { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 8px; }
  .step {
    padding: 8px 10px; border-radius: 8px; border: 1px solid var(--border); background: #0e1529;
    font-size: 11.5px; color: var(--muted);
  }
  .step.active { border-color: var(--warn); color: #fde68a; background: rgba(245,158,11,0.12); }
  .step strong { display: block; color: var(--text); margin-bottom: 2px; font-size: 12px; }
  .events { flex: 1; min-height: 220px; max-height: 410px; overflow-y: auto; font-family: Consolas, monospace; font-size: 12px; }
  .ev-row { padding: 5px 8px; border-bottom: 1px solid rgba(255,255,255,0.05); display: flex; gap: 8px; }
  .ev-type { font-weight: 700; min-width: 155px; color: var(--accent); }
  .ev-type.ROOT_CAUSE_REASONING { color: #fca5a5; }
  .ev-type.MITIGATION_APPLIED { color: #fbbf24; }
  .ev-type.FALLBACK_ESCALATION { color: #c084fc; }
  .ev-type.RECOVERY_VERIFIED { color: #4ade80; }
  table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
  th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid rgba(255,255,255,0.07); }
  th { color: var(--muted); font-weight: 600; }
  .status-line { font-size: 12px; color: var(--muted); margin-left: auto; }
</style>
</head>
<body>

<div class="header">
  <div class="title">
    <h1>IARM: ShopPulse E-Commerce Multi-Resource Agent</h1>
    <p>4 Business Microservices (Gateway, Products, Orders, Payment, Ledger) + 4 Separate Postgres DBs &bull; Dynamic MAPE-K Agent</p>
  </div>
  <div class="badges">
    <span id="badge-mode" class="badge">MODE: LIVE</span>
    <span id="badge-state" class="badge">STATE: STOPPED</span>
    <span id="badge-latency" class="badge">P95: -- ms</span>
    <span id="badge-node" class="badge">NODE: --</span>
    <span id="badge-pf" class="badge">PORT 8000: --</span>
  </div>
</div>

<div class="traffic-bar">
  <div class="t-item"><span>Live User Traffic (RPS)</span><strong id="tr-rps">0.0 req/s</strong></div>
  <div class="t-item"><span>Browse P50 / P95 Latency</span><strong id="tr-lat">0.0 / 0.0 ms</strong></div>
  <div class="t-item"><span>Total Requests Served</span><strong id="tr-reqs">0</strong></div>
  <div class="t-item"><span>Checkout Orders (orders-db)</span><strong id="tr-orders">0</strong></div>
  <div class="t-item"><span>Ledger Records (ledger-db)</span><strong id="tr-ledger">0</strong></div>
</div>

<div class="controls">
  <span class="group-label">Agent Console:</span>
  <button class="primary" onclick="startAgent('live')">Start Live K8s Agent</button>
  <button class="danger" onclick="stopAgent()">Stop Agent</button>
  <span class="divider"></span>
  <button id="btn-policy" class="ok" onclick="togglePolicy()">Agent Auto-Fix: ON</button>
  <button class="btn-link" onclick="openStorefront('/store')">Open ShopPulse Store (/store)</button>
  <button class="btn-link" onclick="openStorefront('/ledger')">Open Ledger Analytics (/ledger)</button>
  <span id="trigger-msg" class="status-line">Ready</span>
</div>

<div class="grid-2" style="margin-bottom:14px;">
  <div class="card">
    <div class="section-title">
      <span>A. Customer Workload Controller (Victim: Storefront)</span>
      <span class="badge ok">Role: VICTIM</span>
    </div>
    <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;">
      <label style="font-size:12px;color:var(--muted);">
        Concurrent Shoppers: <strong id="lbl-users" style="color:var(--text);">4</strong>
        <br/>
        <input id="cfg-users" type="range" min="1" max="25" value="4" oninput="document.getElementById('lbl-users').textContent=this.value" style="width:155px;accent-color:var(--accent);" />
      </label>
      <label style="font-size:12px;color:var(--muted);">
        SLO Limit (ms):
        <br/>
        <input id="cfg-slo" type="number" min="60" max="500" value="120" style="width:80px;background:#0e1529;color:var(--text);border:1px solid var(--border);border-radius:6px;padding:5px 8px;" />
      </label>
      <button class="ok" onclick="startTraffic()">Start / Apply Traffic</button>
      <button onclick="stopTraffic()">Stop Traffic</button>
    </div>
    <div id="victim-impact-line" style="font-size:11.5px;color:var(--muted);margin-top:8px;">
      Hold Concurrent Shoppers constant across Stages A &rarr; B &rarr; C to isolate Ledger's impact cleanly.
    </div>
  </div>

  <div class="card">
    <div class="section-title">
      <span>C. Aggressor Workload (ledger-analytics-service)</span>
      <span id="agg-state-badge" class="badge">State: IDLE</span>
    </div>
    <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;">
      <label style="font-size:12px;color:var(--muted);">
        Workload Type:
        <br/>
        <select id="cfg-mode" onchange="updateSelectedWorkload()" style="background:#0e1529;color:var(--text);border:1px solid var(--border);border-radius:6px;padding:6px 8px;font-size:12px;">
          <option value="cpu">Sales analytics &ndash; CPU intensive</option>
          <option value="memory">History cache &ndash; memory intensive</option>
          <option value="disk">Receipt export &ndash; disk intensive</option>
          <option value="network">Feed synchronization &ndash; network intensive</option>
        </select>
      </label>
      <label style="font-size:12px;color:var(--muted);">
        Records to process: <strong id="lbl-records" style="color:var(--text);">25,000</strong>
        <br/>
        <input id="cfg-records" type="range" min="1000" max="100000" step="1000" value="25000" oninput="updateSelectedWorkload()" style="width:150px;accent-color:var(--warn);" />
      </label>
      <div style="font-size:12px;color:var(--muted);">
        Parallel workers:
        <div style="display:flex;gap:4px;margin-top:3px;" id="worker-btns">
          <button onclick="setWorkers(1)">1</button>
          <button onclick="setWorkers(2)">2</button>
          <button onclick="setWorkers(4)">4</button>
          <button onclick="setWorkers(8)" class="primary">8</button>
          <button onclick="setWorkers(16)">16</button>
          <button onclick="setWorkers(24)">24</button>
        </div>
      </div>
    </div>
    <div style="display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:8px;margin-top:10px;">
      <span id="selected-workload-txt" style="font-size:12px;color:#fde68a;font-weight:600;">Selected workload: Sales Analytics &middot; 25,000 records &middot; 8 workers</span>
      <div style="display:flex;gap:8px;">
        <button class="danger" onclick="applyAggressorConfig()">Start Real Batch Job</button>
        <button class="ok" onclick="resetAggressor()">Stop / Reset Ledger</button>
      </div>
    </div>
    <div id="ledger-live-progress" style="font-size:11.5px;color:var(--muted);margin-top:6px;">Ledger Job Status: Idle (0 records processing)</div>
  </div>
</div>

<div class="grid-4">
  <div class="card" id="card-CPU">
    <div class="res-head"><span class="res-name">CPU</span><span class="res-score">Score: <span id="score-CPU">0.00</span></span></div>
    <div class="res-sub">CPU Queue Wait (Alert if Score &ge; 1.00 | Limit: 50% CPU or 10% PSI)</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-CPU"></div></div>
    <div class="res-metric" id="metric-CPU">Victim: 0.0% | Ledger: 0.0% | Wait (PSI): 0.0%</div>
  </div>
  <div class="card" id="card-MEMORY">
    <div class="res-head"><span class="res-name">Memory (RAM)</span><span class="res-score">Score: <span id="score-MEMORY">0.00</span></span></div>
    <div class="res-sub">RAM Pressure &amp; Faults (Alert if Score &ge; 1.00 | Limit: 75% RAM)</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-MEMORY"></div></div>
    <div class="res-metric" id="metric-MEMORY">Victim: 0.00 | Ledger: 0.00 | Faults: 0</div>
  </div>
  <div class="card" id="card-DISK_IO">
    <div class="res-head"><span class="res-name">Disk I/O</span><span class="res-score">Score: <span id="score-DISK_IO">0.00</span></span></div>
    <div class="res-sub">Disk Read/Write Queue (Alert if Score &ge; 1.00 | Limit: 15 MiB/s)</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-DISK_IO"></div></div>
    <div class="res-metric" id="metric-DISK_IO">Victim: 0.0 MiB/s | Ledger: 0.0 MiB/s | Wait (PSI): 0.0%</div>
  </div>
  <div class="card" id="card-NETWORK">
    <div class="res-head"><span class="res-name">Network</span><span class="res-score">Score: <span id="score-NETWORK">0.00</span></span></div>
    <div class="res-sub">Shared Node Bandwidth (Alert if Score &ge; 1.00 | Limit: 20 MiB/s)</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-NETWORK"></div></div>
    <div class="res-metric" id="metric-NETWORK">Victim: 0.00 MiB/s | Ledger: 0.0 MiB/s | Drops: 0</div>
  </div>
</div>

<div class="grid-2">
  <div class="card">
    <div class="section-title">
      <span>B. Victim Storefront Latency vs. SLO (<span id="slo-val">120</span> ms)</span>
      <span id="streak-val" style="font-size:12px; color:var(--muted);">Streak: 0</span>
    </div>
    <div class="chart-box">
      <svg id="latency-svg" viewBox="0 0 600 180" width="100%" height="100%"></svg>
    </div>
  </div>

  <div class="card">
    <div class="section-title">
      <span>D. IARM Agent Reasoning &amp; Escalation Proof</span>
      <span id="culprit-pill" class="badge">Culprit: None</span>
    </div>
    <div id="victim-link-proof" style="font-size:12px;padding:7px 10px;border-radius:8px;background:#0c1428;border:1px solid var(--border);margin-bottom:8px;color:#cbd5e1;">
      Topology Link: Checking Victim &amp; Ledger pod placement...
    </div>
    <div id="reason-box" class="reason-box">Waiting for telemetry windows...</div>
    <div style="font-size:12px; color:var(--muted);" id="action-desc">Action: None applied yet.</div>
    <div class="ladder">
      <div class="step" id="lvl-1"><strong>Level 1: Throttle</strong>Cap Ledger resource limit (CPU / Mem / IO / Net)</div>
      <div class="step" id="lvl-2"><strong>Level 2: Isolate</strong>Move Ledger pod to another worker node</div>
      <div class="step" id="lvl-3"><strong>Level 3: Shed Load</strong>Scale down extra Ledger batch pods</div>
    </div>
  </div>
</div>

<div class="grid-2">
  <div class="card" style="display:flex;flex-direction:column;">
    <div class="section-title"><span>Live Agent Decisions &amp; Event Log</span></div>
    <div class="events" id="events-box"></div>
  </div>

  <div class="card">
    <div class="section-title">
      <span>Kubernetes Pods, Limits &amp; Verified Node Placement</span>
      <span id="ledger-k8s-diff" class="badge">Ledger CPU Limit: 16</span>
    </div>
    <table>
      <thead><tr><th>Deployment</th><th>Role</th><th>Ready</th><th>CPU Limit</th><th>Mem Limit</th><th>Verified Pod Node</th></tr></thead>
      <tbody id="k8s-tbody"><tr><td colspan="6" style="color:var(--muted);">No live cluster data</td></tr></tbody>
    </table>
  </div>
</div>

<div class="card" style="margin-bottom:14px;">
  <div class="section-title">
    <span>Stage A / B / C Scientific Proof (Shoppers Held Constant &rarr; Victim vs. Ledger Comparison)</span>
    <button onclick="resetStages()">Clear Table</button>
  </div>
  <table>
    <thead>
      <tr>
        <th>Measured Metric</th>
        <th>Stage A: Normal Baseline</th>
        <th>Stage B: Ledger Interference</th>
        <th>Stage C: After IARM Agent</th>
      </tr>
    </thead>
    <tbody id="stage-proof-tbody">
      <tr><td colspan="4" style="color:var(--muted);">Run Traffic (Stage A) &rarr; Start Ledger Batch (Stage B) &rarr; Watch IARM Agent Mitigate (Stage C).</td></tr>
    </tbody>
  </table>
</div>

<script>
async function post(url) {
  const res = await fetch(url, { method: 'POST' });
  const data = await res.json();
  if (!res.ok) alert(data.detail || 'Request failed');
  refresh();
}
function startAgent(mode) { post('/api/agent/start?mode=' + mode); }
function stopAgent() { post('/api/agent/stop'); }
function ensurePF() { post('/api/port-forward/start'); }
async function openStorefront(path = '/store') {
  const win = window.open('about:blank', '_blank');
  try {
    await fetch('/api/port-forward/start', { method: 'POST' });
  } catch (e) {}
  const targetUrl = 'http://localhost:8000' + (path || '/store');
  if (win) win.location = targetUrl;
  else window.open(targetUrl, '_blank');
  refresh();
}
function startTraffic() {
  const w = document.getElementById('cfg-users').value;
  const slo = document.getElementById('cfg-slo').value;
  post(`/api/traffic/start?workers=${encodeURIComponent(w)}&slo_ms=${encodeURIComponent(slo)}`);
}
function stopTraffic() { post('/api/traffic/stop'); }
let selectedWorkers = 8;
function setWorkers(n) {
  selectedWorkers = n;
  document.querySelectorAll('#worker-btns button').forEach(btn => {
    btn.className = Number(btn.textContent) === n ? 'primary' : '';
  });
  updateSelectedWorkload();
}
function updateSelectedWorkload() {
  const modeMap = {
    cpu: 'Sales Analytics (CPU)',
    memory: 'History Cache (Memory)',
    disk: 'Receipt Export (Disk I/O)',
    network: 'Feed Sync (Network)',
  };
  const m = document.getElementById('cfg-mode').value;
  const rec = Number(document.getElementById('cfg-records').value);
  document.getElementById('lbl-records').textContent = rec.toLocaleString('en-US');
  document.getElementById('selected-workload-txt').textContent =
    `Selected workload: ${modeMap[m] || m} \u00B7 ${rec.toLocaleString('en-US')} records \u00B7 ${selectedWorkers} workers`;
}
let currentAutoMitigate = true;
function trigger(name) { post('/api/scenario/' + name); }
function scheduleSpike() { post('/api/auto-spike'); }
function applyAggressorConfig() {
  const m = document.getElementById('cfg-mode').value;
  const rec = document.getElementById('cfg-records').value;
  post(`/api/config/aggressor?mode=${encodeURIComponent(m)}&workers=${encodeURIComponent(selectedWorkers)}&records=${encodeURIComponent(rec)}&replicas=1`);
}
function resetAggressor() {
  post('/api/config/aggressor?mode=idle&workers=8&records=25000&replicas=1');
}
function resetStages() { post('/api/metrics/reset-stages'); }
function togglePolicy() {
  post('/api/config/agent?auto_mitigate=' + (!currentAutoMitigate ? 'true' : 'false'));
}

function drawChart(history, slo) {
  const svg = document.getElementById('latency-svg');
  const w = 600, h = 180, pad = 28;
  const vals = (history || []).map(p => p.latency_ms);
  const maxV = Math.max(slo * 1.4, ...(vals.length ? vals : [0]), 150);
  const yFor = v => h - pad - ((v / maxV) * (h - 2 * pad));
  const sloY = yFor(slo);

  if (!history || history.length === 0) {
    svg.innerHTML = `
      <line x1="${pad}" y1="${sloY.toFixed(1)}" x2="${w-pad}" y2="${sloY.toFixed(1)}" stroke="#ef4444" stroke-dasharray="6 4" stroke-width="1.5" />
      <text x="${w-pad}" y="${(sloY-5).toFixed(1)}" fill="#ff8b8b" font-size="11" text-anchor="end">SLO ${slo} ms</text>
      <text x="300" y="125" fill="#93a3c8" font-size="12.5" text-anchor="middle">Start Customer Traffic or Live K8s Agent to stream Storefront latency...</text>
    `;
    return;
  }
  const xFor = i => history.length === 1 ? w / 2 : pad + (i / (history.length - 1)) * (w - 2 * pad);
  const pts = history.map((p, i) => `${xFor(i).toFixed(1)},${yFor(p.latency_ms).toFixed(1)}`).join(' ');
  const dots = history.map((p, i) => {
    const col = p.latency_ms > slo ? '#ef4444' : '#22c55e';
    return `<circle cx="${xFor(i).toFixed(1)}" cy="${yFor(p.latency_ms).toFixed(1)}" r="4" fill="${col}" />`;
  }).join('');

  svg.innerHTML = `
    <line x1="${pad}" y1="${sloY.toFixed(1)}" x2="${w-pad}" y2="${sloY.toFixed(1)}" stroke="#ef4444" stroke-dasharray="6 4" stroke-width="1.5" />
    <text x="${w-pad}" y="${(sloY-5).toFixed(1)}" fill="#ff8b8b" font-size="11" text-anchor="end">SLO ${slo} ms</text>
    <text x="${pad}" y="14" fill="#93a3c8" font-size="11">Peak: ${Math.max(...vals).toFixed(1)} ms</text>
    <polyline fill="none" stroke="#4f8cff" stroke-width="2.5" points="${pts}" />
    ${dots}
  `;
}

async function refresh() {
  try {
    const res = await fetch('/api/status');
    const s = await res.json();
    const a = s.agent || {};
    const tel = s.telemetry || {};
    const t = s.traffic || {};
    const obs = a.last_observation || tel.observation;
    const det = a.last_detection || tel.detection;
    const rsn = a.last_reasoning || tel.reasoning;
    const act = a.last_action;

    const browseLat = t.browse_p95_ms || t.p95_latency_ms || 0;
    document.getElementById('tr-rps').textContent = (t.rps || 0).toFixed(1) + ' req/s';
    document.getElementById('tr-lat').textContent = `${(t.p50_latency_ms || 0).toFixed(1)} / ${browseLat.toFixed(1)} ms`;
    document.getElementById('tr-reqs').textContent = t.total_requests || 0;
    document.getElementById('tr-orders').textContent = t.total_orders || 0;
    const ldgEl = document.getElementById('tr-ledger');
    if (ldgEl) {
      ldgEl.textContent = s.ledger_total_count !== null && s.ledger_total_count !== undefined
        ? s.ledger_total_count
        : (t.total_orders || 0);
    }

    document.getElementById('badge-mode').textContent = 'MODE: ' + s.mode.toUpperCase();
    const stBadge = document.getElementById('badge-state');
    stBadge.textContent = 'STATE: ' + a.state;
    stBadge.className = 'badge ' + (
      a.state === 'RECOVERED' ? 'ok' :
      (a.state === 'INTERFERENCE_DETECTED' || a.state === 'ERROR') ? 'danger' :
      a.state === 'VERIFYING_RECOVERY' ? 'warn' : ''
    );

    const pfBadge = document.getElementById('badge-pf');
    pfBadge.textContent = 'PORT 8000: ' + (s.port_forward_active ? 'OPEN' : 'CLOSED');
    pfBadge.className = 'badge ' + (s.port_forward_active ? 'ok' : '');

    document.getElementById('slo-val').textContent = s.slo_ms;
    document.getElementById('trigger-msg').textContent = s.busy_action || s.last_trigger_message;

    const latBadge = document.getElementById('badge-latency');
    const nodeBadge = document.getElementById('badge-node');
    if (obs) {
      const vic = obs.victim || {};
      latBadge.textContent = `P95: ${obs.latency_ms.toFixed(1)} ms`;
      latBadge.className = 'badge ' + (obs.latency_ms > s.slo_ms ? 'danger' : 'ok');
      nodeBadge.textContent = `NODE: ${obs.victim_node || 'iarm-worker2'} (${obs.colocated_aggressors || 0} batch)`;

      document.getElementById('metric-CPU').textContent =
        `Victim: ${(vic.cpu_percent || 0).toFixed(1)}% | Ledger: ${(obs.cpu?.aggressor_cpu_percent || 0).toFixed(1)}% | Wait (PSI): ${(obs.cpu?.pressure_avg10 || 0).toFixed(2)}%`;
      document.getElementById('metric-MEMORY').textContent =
        `Victim: ${(vic.memory_ratio || 0).toFixed(2)} | Ledger: ${(obs.memory?.aggressor_memory_ratio || 0).toFixed(2)} | Faults: ${obs.memory?.victim_major_faults_delta || 0}`;
      document.getElementById('metric-DISK_IO').textContent =
        `Victim: ${(vic.disk_mb_s || 0).toFixed(1)} MiB/s | Ledger: ${(obs.disk?.aggressor_disk_mb_s || 0).toFixed(1)} MiB/s | Wait (PSI): ${(obs.disk?.pressure_avg10 || 0).toFixed(2)}%`;
      document.getElementById('metric-NETWORK').textContent =
        `Victim: ${(vic.net_mb_s || 0).toFixed(2)} MiB/s | Ledger: ${(obs.network?.aggressor_net_mb_s || 0).toFixed(1)} MiB/s | Drops: ${obs.network?.packet_drops_delta || 0}`;
    } else {
      if (browseLat > 0) {
        latBadge.textContent = `P95: ${browseLat.toFixed(1)} ms`;
        latBadge.className = 'badge ' + (browseLat > s.slo_ms ? 'danger' : 'ok');
      } else {
        latBadge.textContent = 'P95: -- ms';
        latBadge.className = 'badge';
      }
      const depItems = (s.deployments && s.deployments.items) || [];
      const gwDep = depItems.find(x => x.name === 'api-gateway');
      if (gwDep) {
        const wName = (gwDep.nodeSelector || {})['iarm.dev/worker'] || 'two';
        nodeBadge.textContent = `NODE: iarm-worker${wName === 'two' ? '2' : ''} (ready)`;
      }
    }

    if (det) {
      document.getElementById('streak-val').textContent =
        `Streak: ${det.consecutive_positive_windows}/${det.required_windows} | Primary: ${det.primary_resource}`;
      const scores = det.resource_scores || {};
      ['CPU', 'MEMORY', 'DISK_IO', 'NETWORK'].forEach(r => {
        const sc = scores[r] || 0;
        document.getElementById('score-' + r).textContent = sc.toFixed(2);
        document.getElementById('bar-' + r).style.width = Math.min(100, (sc / 5.0) * 100).toFixed(0) + '%';
        const hot = (det.active_bottlenecks || []).includes(r) || sc >= 1.0;
        document.getElementById('card-' + r).className = 'card' + (hot ? ' hot' : '');
      });
    }

    if (rsn) {
      const rb = document.getElementById('reason-box');
      rb.textContent = rsn.summary;
      rb.className = 'reason-box' + (rsn.has_root_cause ? ' alert' : '');
      document.getElementById('culprit-pill').textContent = 'Culprit: ' + (rsn.culprit_deployment || 'None');
    }

    document.getElementById('action-desc').textContent = act ? act.description : 'Action: Monitoring within SLO.';
    [1, 2, 3].forEach(l => {
      document.getElementById('lvl-' + l).className = 'step' + (act && act.level === l ? ' active' : '');
    });

    drawChart(s.history, s.slo_ms);

    document.getElementById('events-box').innerHTML = (s.events || []).map(e =>
      `<div class="ev-row"><span style="color:var(--muted)">${e.time.split(' ')[1]}</span><span class="ev-type ${e.type}">${e.type}</span><span>${e.message}</span></div>`
    ).join('');

    currentAutoMitigate = a.auto_mitigate !== false;
    const polBtn = document.getElementById('btn-policy');
    if (polBtn) {
      polBtn.textContent = currentAutoMitigate ? 'Agent Auto-Fix: ON' : 'Monitor Only (Auto-Fix OFF)';
      polBtn.className = currentAutoMitigate ? 'ok' : 'danger';
    }

    const lj = s.ledger_job || {};
    const liveEl = document.getElementById('ledger-live-progress');
    if (liveEl) {
      liveEl.textContent = lj.active_mode && lj.active_mode !== 'idle'
        ? `Ledger Job Status: Processing ${lj.active_mode.toUpperCase()} (${(lj.records_processed || 0).toLocaleString('en-US')} records processed | ${lj.alive_workers || 0} live processes | ${lj.elapsed_seconds || 0}s)`
        : 'Ledger Job Status: Idle (0 batch processes running)';
    }

    const tbody = document.getElementById('k8s-tbody');
    if (s.deployments && s.deployments.items && s.deployments.items.length) {
      const ledgerDep = s.deployments.items.find(x => x.name === 'ledger-analytics-service');
      const gwDep = s.deployments.items.find(x => x.name === 'api-gateway');
      const diffEl = document.getElementById('ledger-k8s-diff');
      const aggBadge = document.getElementById('agg-state-badge');
      const linkBox = document.getElementById('victim-link-proof');

      const vNode = (gwDep && gwDep.pod_node && gwDep.pod_node !== '-') ? gwDep.pod_node : 'iarm-worker2';
      const lNode = (ledgerDep && ledgerDep.pod_node && ledgerDep.pod_node !== '-') ? ledgerDep.pod_node : 'iarm-worker2';
      const init = s.initial_ledger_k8s || { cpu_limit: '16', node: 'iarm-worker2' };
      const curLimit = (ledgerDep && ledgerDep.cpu_limit) ? ledgerDep.cpu_limit : '16';
      const isJobRunning = lj.active_mode && lj.active_mode !== 'idle';
      const isThrottled = ledgerDep && curLimit !== init.cpu_limit;
      const isIsolated = ledgerDep && lNode !== vNode && lNode !== 'Pending';

      if (aggBadge) {
        let lbl = 'IDLE';
        let cls = 'badge ok';
        if (isIsolated) { lbl = isJobRunning ? 'RUNNING (ISOLATED)' : 'ISOLATED'; cls = 'badge ok'; }
        else if (isThrottled) { lbl = isJobRunning ? 'RUNNING (THROTTLED)' : 'THROTTLED'; cls = 'badge warn'; }
        else if (isJobRunning) { lbl = 'RUNNING (UNCONSTRAINED)'; cls = 'badge danger'; }
        aggBadge.textContent = 'State: ' + lbl;
        aggBadge.className = cls;
      }

      if (linkBox) {
        const coloc = (vNode === lNode);
        const latTxt = obs ? `${obs.latency_ms.toFixed(1)} ms` : `${browseLat.toFixed(1)} ms`;
        const psiTxt = obs ? `${(obs.cpu?.pressure_avg10 || 0).toFixed(2)}%` : '0.00%';
        linkBox.innerHTML = coloc
          ? `<b style="color:#fbbf24;">SHARED NODE RISK:</b> Victim (<b>${vNode}</b>) &amp; Ledger (<b>${lNode}</b>) share one node &bull; Response: <b>${latTxt}</b> (SLO ${s.slo_ms} ms) &bull; CPU Wait (PSI): <b>${psiTxt}</b>`
          : `<b style="color:#4ade80;">ISOLATED (PROTECTED):</b> Victim on <b>${vNode}</b> &ne; Ledger on <b>${lNode}</b> (${ledgerDep ? ledgerDep.pod_phase : 'Running'}) &bull; Response: <b>${latTxt}</b>`;
      }

      if (ledgerDep && diffEl) {
        const changed = curLimit !== init.cpu_limit || lNode !== init.node;
        diffEl.textContent = changed
          ? `Ledger K8s: ${init.cpu_limit} (${init.node}) \u2192 ${curLimit} (${lNode} [${ledgerDep.pod_phase}])`
          : `Ledger Limit: ${curLimit} | Pod Node: ${lNode} [${ledgerDep.pod_phase}]`;
        diffEl.className = 'badge ' + (changed ? 'warn' : '');
      }
      tbody.innerHTML = s.deployments.items.map(d => {
        const cls = d.role && d.role.startsWith('AGGRESSOR') ? 'danger' : (d.role && d.role.startsWith('VICTIM') ? 'ok' : '');
        const ndDisplay = (d.pod_node && d.pod_node !== '-') ? `${d.pod_node} (${d.pod_phase})` : ((d.nodeSelector || {})['iarm.dev/worker'] || '-');
        return `<tr><td>${d.name}</td><td><span class="badge ${cls}">${d.role || ''}</span></td><td>${d.ready}/${d.desired}</td><td><b>${d.cpu_limit || '-'}</b></td><td>${d.mem_limit || '-'}</td><td>${ndDisplay}</td></tr>`;
      }).join('');
    }

    const sm = s.stage_metrics || {};
    const b = sm.before, d = sm.during, af = sm.after;
    const fmt = (obj, fn) => obj ? fn(obj) : '<span style="color:var(--muted);">Waiting...</span>';
    document.getElementById('stage-proof-tbody').innerHTML = `
      <tr><td>Concurrent Shoppers (Constant)</td><td>${fmt(b, x => x.shoppers + ' shoppers (' + x.rps + ' req/s)')}</td><td>${fmt(d, x => x.shoppers + ' shoppers (' + x.rps + ' req/s)')}</td><td>${fmt(af, x => x.shoppers + ' shoppers (' + x.rps + ' req/s)')}</td></tr>
      <tr><td>Victim Browse Latency vs SLO (${s.slo_ms} ms)</td><td style="color:#86efac;">${fmt(b, x => x.latency_ms + ' ms')}</td><td style="color:#fca5a5;">${fmt(d, x => x.latency_ms + ' ms')}</td><td style="color:#86efac;">${fmt(af, x => x.latency_ms + ' ms')}</td></tr>
      <tr><td>Victim CPU Wait (PSI)</td><td>${fmt(b, x => x.cpu_psi + '%')}</td><td>${fmt(d, x => x.cpu_psi + '%')}</td><td>${fmt(af, x => x.cpu_psi + '%')}</td></tr>
      <tr><td>Ledger CPU Usage</td><td>${fmt(b, x => x.cpu_pct + '%')}</td><td>${fmt(d, x => x.cpu_pct + '%')}</td><td>${fmt(af, x => x.cpu_pct + '%')}</td></tr>
      <tr><td>Ledger Batch &amp; Agent State</td><td>${fmt(b, x => x.job_mode + ' / ' + x.state)}</td><td>${fmt(d, x => x.job_mode + ' / ' + x.state)}</td><td>${fmt(af, x => x.job_mode + ' (controlled) / ' + x.state)}</td></tr>
    `;
  } catch (err) {
    console.error(err);
  }
}

refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    print(f"Starting IARM FastAPI Dashboard at http://127.0.0.1:{DASHBOARD_PORT}")
    uvicorn.run(app, host="127.0.0.1", port=DASHBOARD_PORT, log_level="warning")
