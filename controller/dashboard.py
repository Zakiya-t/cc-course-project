"""
FastAPI Backend + Interactive Web Dashboard for IARM.
Connects the browser UI directly to IARMAgent, MultiResourceInterferenceDetector,
InterferenceReasoner, MitigationPlanner, and live Kubernetes kubectl commands
(plus a built-in Simulation mode for instant multi-resource demos).

Run with:
    python controller/dashboard.py
Then open:
    http://127.0.0.1:8080
"""

from collections import deque
from contextlib import asynccontextmanager
import json
import os
import socket
import subprocess
import sys
import threading
import time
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
from live_monitor import NAMESPACE, collect_multi_resource_observation
from mitigator import MitigationPlanner
from reasoner import InterferenceReasoner


DASHBOARD_PORT = int(os.getenv("IARM_DASHBOARD_PORT", "8090"))
VICTIM_DEFAULT_URL = "http://localhost:8000/work/all"


class DashboardController:
    """Manages either Live Kubernetes or Simulation IARMAgent + kubectl actions."""

    def __init__(self):
        self.lock = threading.RLock()
        self.mode = "live"  # "live" | "simulate"
        self.victim_url = VICTIM_DEFAULT_URL
        self.sim_cluster = None
        self.history = deque(maxlen=40)
        self.port_forward_proc = None
        self.busy_action = None
        self.last_trigger_message = "Ready"
        self.agent = self._build_live_agent()

    def _build_live_agent(self):
        return IARMAgent(
            detector=MultiResourceInterferenceDetector(
                latency_slo_ms=115.0,
                consecutive_windows=2,
            ),
            reasoner=InterferenceReasoner(),
            mitigator=MitigationPlanner(),
            observation_fn=lambda: self._record_obs(
                collect_multi_resource_observation(self.victim_url)
            ),
            verify_grace_windows=2,
        )

    def _build_sim_agent(self, tags):
        self.sim_cluster = SimCluster(tags)
        return IARMAgent(
            detector=MultiResourceInterferenceDetector(
                latency_slo_ms=120.0,
                consecutive_windows=3,
            ),
            reasoner=InterferenceReasoner(),
            mitigator=MitigationPlanner(executor=self.sim_cluster),
            observation_fn=lambda: self._record_obs(self.sim_cluster.observe()),
            verify_grace_windows=2,
        )

    def _record_obs(self, obs):
        self.history.append({
            "time": time.strftime("%H:%M:%S"),
            "latency_ms": round(obs["latency_ms"], 2),
        })
        return obs

    def is_port_open(self, port=8000):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.4)
            return s.connect_ex(("127.0.0.1", port)) == 0

    def ensure_port_forward(self):
        if self.is_port_open(8000):
            return {"status": "already_active", "port": 8000}

        creationflags = 0
        if os.name == "nt":
            creationflags = subprocess.CREATE_NO_WINDOW

        self.port_forward_proc = subprocess.Popen(
            ["kubectl", "port-forward", "svc/iarm-victim", "8000:8000", "-n", NAMESPACE],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=creationflags,
        )
        for _ in range(15):
            if self.is_port_open(8000):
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
            items = []
            for d in data.get("items", []):
                node_sel = (
                    d.get("spec", {})
                    .get("template", {})
                    .get("spec", {})
                    .get("nodeSelector", {})
                )
                items.append({
                    "name": d["metadata"]["name"],
                    "desired": d.get("spec", {}).get("replicas", 0),
                    "ready": d.get("status", {}).get("readyReplicas", 0),
                    "nodeSelector": node_sel,
                })
            return {"available": True, "items": items}
        except Exception as exc:
            return {"available": False, "error": str(exc), "items": []}

    def start_agent(self, mode="live"):
        with self.lock:
            if self.agent.running:
                self.agent.stop()
                time.sleep(0.3)

            self.mode = mode
            self.history.clear()
            if mode == "simulate":
                self.agent = self._build_sim_agent([])
                self.last_trigger_message = "Simulation agent started (Baseline)"
            else:
                self.ensure_port_forward()
                self.victim_url = VICTIM_DEFAULT_URL
                self.agent = self._build_live_agent()
                self.last_trigger_message = "Live Kubernetes agent started"

            self.agent.start(require_live_pods=False)
            return self.status()

    def stop_agent(self):
        with self.lock:
            self.agent.stop()
            self.last_trigger_message = "Agent stopped"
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
        for dep in (
            "iarm-cpu-aggressor",
            "iarm-memory-aggressor",
            "iarm-disk-aggressor",
            "iarm-network-aggressor",
        ):
            self._run_kubectl("scale", f"deployment/{dep}", "-n", NAMESPACE, "--replicas=0")
        self._run_kubectl(
            "patch", "deployment", "iarm-cpu-aggressor", "-n", NAMESPACE,
            "--type=strategic",
            "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"},"containers":[{"name":"cpu-aggressor","resources":{"requests":{"cpu":"500m"},"limits":{"cpu":"1000m"}}}]}}}}',
        )
        self._run_kubectl(
            "patch", "deployment", "iarm-network-aggressor", "-n", NAMESPACE,
            "--type=strategic",
            "-p", '{"spec":{"template":{"spec":{"nodeSelector":{"iarm.dev/worker":"two"}}}}}',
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

        # Live Kubernetes mode: run kubectl in background thread so UI stays responsive
        def _bg():
            try:
                with self.lock:
                    self.busy_action = f"Applying live scenario: {name}..."
                if name == "reset":
                    self._reset_live_cluster()
                    self.victim_url = VICTIM_DEFAULT_URL
                    self.last_trigger_message = "Reset all live aggressors to 0 replicas."
                    return

                self._reset_live_cluster()
                dep_map = {
                    "cpu": ("iarm-cpu-aggressor", 18, "http://localhost:8000/work?iterations=1000000", 110.0),
                    "memory": ("iarm-memory-aggressor", 8, "http://localhost:8000/work/memory?size_mb=48&passes=4", 115.0),
                    "disk": ("iarm-disk-aggressor", 8, "http://localhost:8000/work/disk?kb=2048&sync=true", 115.0),
                    "network": ("iarm-network-aggressor", 14, "http://localhost:8000/work/network?size_kb=8192", 100.0),
                    "multi": ("iarm-cpu-aggressor", 16, VICTIM_DEFAULT_URL, 115.0),
                    "escalate": ("iarm-network-aggressor", 14, "http://localhost:8000/work/network?size_kb=8192", 100.0),
                }
                dep, replicas, v_url, slo = dep_map[name]
                self.victim_url = v_url
                self.agent.detector.latency_slo_ms = slo
                self.agent.detector.positive_streak = 0
                self.agent.mitigator.reset()
                with self.agent.lock:
                    self.agent.mitigation_applied = False
                    self.agent.windows_since_mitigation = 0

                self._run_kubectl("scale", f"deployment/{dep}", "-n", NAMESPACE, f"--replicas={replicas}")
                if name == "multi":
                    self._run_kubectl("scale", "deployment/iarm-disk-aggressor", "-n", NAMESPACE, "--replicas=6")
                self._run_kubectl("rollout", "status", f"deployment/{dep}", "-n", NAMESPACE, "--timeout=90s")
                self.last_trigger_message = f"Live scenario active: {dep} ({replicas} replicas)."
            except Exception as exc:
                self.last_trigger_message = f"Scenario error: {exc}"
            finally:
                with self.lock:
                    self.busy_action = None

        threading.Thread(target=_bg, daemon=True).start()
        return {"accepted": True, "scenario": name, **self.status()}

    def status(self):
        agent_status = self.agent.status()
        return {
            "mode": self.mode,
            "victim_url": self.victim_url,
            "port_forward_active": self.is_port_open(8000),
            "busy_action": self.busy_action,
            "last_trigger_message": self.last_trigger_message,
            "slo_ms": self.agent.detector.latency_slo_ms,
            "agent": agent_status,
            "events": self.agent.get_events()[-20:][::-1],
            "history": list(self.history),
            "deployments": self.get_k8s_deployments() if self.mode == "live" else {"available": False, "items": []},
        }


controller = DashboardController()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    controller.agent.stop()
    controller.stop_port_forward()


app = FastAPI(
    title="IARM Autonomous Multi-Resource Agent Dashboard",
    description="Real-time Kubernetes interference detection, root-cause reasoning, and fallback mitigation.",
    version="2.0.0",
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


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>IARM | Autonomous Multi-Resource Agent</title>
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
    --purple: #a855f7;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Segoe UI', system-ui, sans-serif; }
  body { background: var(--bg); color: var(--text); padding: 18px 22px; }
  .header {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 12px; padding: 16px 20px; background: linear-gradient(135deg, #152040, #0f172e);
    border: 1px solid var(--border); border-radius: 14px; margin-bottom: 16px;
  }
  .title h1 { font-size: 20px; font-weight: 700; letter-spacing: 0.2px; }
  .title p { font-size: 13px; color: var(--muted); margin-top: 4px; }
  .badges { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
  .badge {
    padding: 6px 12px; border-radius: 999px; font-size: 12px; font-weight: 600;
    background: var(--panel-2); border: 1px solid var(--border);
  }
  .badge.ok { border-color: var(--ok); color: var(--ok); background: rgba(34,197,94,0.12); }
  .badge.danger { border-color: var(--danger); color: #ff7b7b; background: rgba(239,68,68,0.14); }
  .badge.warn { border-color: var(--warn); color: #fbbf24; background: rgba(245,158,11,0.12); }
  .controls {
    display: flex; flex-wrap: wrap; gap: 10px; align-items: center;
    padding: 14px 16px; background: var(--panel); border: 1px solid var(--border);
    border-radius: 12px; margin-bottom: 16px;
  }
  .group-label { font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.8px; margin-right: 4px; }
  button {
    cursor: pointer; border: 1px solid var(--border); background: var(--panel-2);
    color: var(--text); padding: 8px 13px; border-radius: 8px; font-size: 12.5px; font-weight: 600;
    transition: all 0.15s ease;
  }
  button:hover { border-color: var(--accent); transform: translateY(-1px); }
  button.primary { background: var(--accent); border-color: var(--accent); color: #fff; }
  button.danger { background: rgba(239,68,68,0.18); border-color: var(--danger); color: #fca5a5; }
  button.ok { background: rgba(34,197,94,0.18); border-color: var(--ok); color: #86efac; }
  .divider { width: 1px; height: 24px; background: var(--border); margin: 0 4px; }
  .grid-4 { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px;
  }
  .card.hot { border-color: var(--danger); box-shadow: 0 0 0 1px rgba(239,68,68,0.35); }
  .res-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
  .res-name { font-size: 14px; font-weight: 700; }
  .res-score { font-size: 13px; font-weight: 700; color: var(--accent); }
  .card.hot .res-score { color: #ff7b7b; }
  .res-sub { font-size: 11.5px; color: var(--muted); min-height: 30px; margin-bottom: 10px; }
  .bar-bg { width: 100%; height: 8px; background: #0d1326; border-radius: 99px; overflow: hidden; margin-bottom: 8px; }
  .bar-fill { height: 100%; width: 0%; background: var(--accent); transition: width 0.3s ease; }
  .card.hot .bar-fill { background: var(--danger); }
  .res-metric { font-size: 12px; color: var(--text); }
  .grid-2 { display: grid; grid-template-columns: 1.25fr 1fr; gap: 14px; margin-bottom: 16px; }
  @media (max-width: 960px) { .grid-2 { grid-template-columns: 1fr; } }
  .section-title { font-size: 14px; font-weight: 700; margin-bottom: 10px; display: flex; justify-content: space-between; align-items: center; }
  .chart-box { background: #0c1224; border: 1px solid var(--border); border-radius: 10px; padding: 10px; height: 210px; }
  .reason-box {
    background: #0d1428; border-left: 4px solid var(--accent); padding: 12px 14px;
    border-radius: 8px; font-size: 13px; line-height: 1.45; margin-bottom: 12px;
  }
  .reason-box.alert { border-left-color: var(--danger); background: rgba(239,68,68,0.08); }
  .ladder { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 8px; }
  .step {
    padding: 9px 10px; border-radius: 8px; border: 1px solid var(--border); background: #0e1529;
    font-size: 11.5px; color: var(--muted);
  }
  .step.active { border-color: var(--warn); color: #fde68a; background: rgba(245,158,11,0.12); }
  .step strong { display: block; color: var(--text); margin-bottom: 2px; font-size: 12px; }
  .evidence-list { list-style: none; margin-top: 8px; font-size: 12px; color: var(--muted); }
  .evidence-list li { padding: 3px 0; border-bottom: 1px dashed rgba(255,255,255,0.06); }
  .events { max-height: 220px; overflow-y: auto; font-family: Consolas, monospace; font-size: 12px; }
  .ev-row { padding: 6px 8px; border-bottom: 1px solid rgba(255,255,255,0.05); display: flex; gap: 8px; }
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
    <h1>IARM: Interference-Aware Multi-Resource Optimization Agent</h1>
    <p>Single Hybrid MAPE-K Agent &bull; Detect + Root-Cause Reason + 3-Level Fallback Mitigation</p>
  </div>
  <div class="badges">
    <span id="badge-mode" class="badge">MODE: LIVE</span>
    <span id="badge-state" class="badge">STATE: STOPPED</span>
    <span id="badge-latency" class="badge">LATENCY: -- ms</span>
    <span id="badge-node" class="badge">NODE: --</span>
    <span id="badge-pf" class="badge">PORT 8000: --</span>
  </div>
</div>

<div class="controls">
  <span class="group-label">Agent:</span>
  <button class="primary" onclick="startAgent('live')">Start Live K8s Agent</button>
  <button class="ok" onclick="startAgent('simulate')">Start Simulation Mode</button>
  <button class="danger" onclick="stopAgent()">Stop</button>
  <button onclick="ensurePF()">Port-Forward :8000</button>
  <div class="divider"></div>
  <span class="group-label">Trigger Interference:</span>
  <button onclick="trigger('cpu')">CPU</button>
  <button onclick="trigger('memory')">Memory</button>
  <button onclick="trigger('disk')">Disk I/O</button>
  <button onclick="trigger('network')">Network</button>
  <button onclick="trigger('multi')">Multi (CPU+Disk)</button>
  <button onclick="trigger('escalate')">Fallback Escalation</button>
  <button class="ok" onclick="trigger('reset')">Reset (Baseline)</button>
  <span id="trigger-msg" class="status-line">Ready</span>
</div>

<div class="grid-4">
  <div class="card" id="card-CPU">
    <div class="res-head"><span class="res-name">CPU</span><span class="res-score" id="score-CPU">0.00</span></div>
    <div class="res-sub">CFS Runqueue Contention &amp; CPU Starvation</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-CPU"></div></div>
    <div class="res-metric" id="metric-CPU">Aggressor CPU: 0.0% | PSI: 0.0%</div>
  </div>
  <div class="card" id="card-MEMORY">
    <div class="res-head"><span class="res-name">Memory</span><span class="res-score" id="score-MEMORY">0.00</span></div>
    <div class="res-sub">Page-Reclaim &amp; Major Page-Fault Thrashing</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-MEMORY"></div></div>
    <div class="res-metric" id="metric-MEMORY">Ratio: 0.00 | PSI: 0.0% | MajFaults: 0</div>
  </div>
  <div class="card" id="card-DISK_IO">
    <div class="res-head"><span class="res-name">Disk I/O</span><span class="res-score" id="score-DISK_IO">0.00</span></div>
    <div class="res-sub">Synchronous Block Write/IOPS Saturation</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-DISK_IO"></div></div>
    <div class="res-metric" id="metric-DISK_IO">0.0 MiB/s | 0 IOPS | PSI: 0.0%</div>
  </div>
  <div class="card" id="card-NETWORK">
    <div class="res-head"><span class="res-name">Network</span><span class="res-score" id="score-NETWORK">0.00</span></div>
    <div class="res-sub">Shared Node NIC Bandwidth &amp; Queueing</div>
    <div class="bar-bg"><div class="bar-fill" id="bar-NETWORK"></div></div>
    <div class="res-metric" id="metric-NETWORK">0.0 MiB/s | Drops: 0</div>
  </div>
</div>

<div class="grid-2">
  <div class="card">
    <div class="section-title">
      <span>Victim Application Latency vs. SLO (<span id="slo-val">115</span> ms)</span>
      <span id="streak-val" style="font-size:12px; color:var(--muted);">Streak: 0</span>
    </div>
    <div class="chart-box">
      <svg id="latency-svg" viewBox="0 0 600 180" width="100%" height="100%"></svg>
    </div>
  </div>

  <div class="card">
    <div class="section-title">
      <span>Root-Cause Reasoning &amp; Mitigation Ladder</span>
      <span id="culprit-pill" class="badge">Culprit: None</span>
    </div>
    <div id="reason-box" class="reason-box">Waiting for telemetry windows...</div>
    <div style="font-size:12px; color:var(--muted);" id="action-desc">Action: None applied yet.</div>
    <div class="ladder">
      <div class="step" id="lvl-1"><strong>Level 1: Throttle</strong>Resource-specific cap (CPU / Mem / IO / Net)</div>
      <div class="step" id="lvl-2"><strong>Level 2: Isolate</strong>Reschedule culprit off victim worker node</div>
      <div class="step" id="lvl-3"><strong>Level 3: Shed Load</strong>Priority scale-down of aggressor pods</div>
    </div>
    <ul class="evidence-list" id="evidence-list"></ul>
  </div>
</div>

<div class="grid-2">
  <div class="card">
    <div class="section-title"><span>Live Agent Decisions &amp; Event Log</span></div>
    <div class="events" id="events-box"></div>
  </div>

  <div class="card">
    <div class="section-title"><span>Kubernetes Deployments (iarm-workloads)</span></div>
    <table>
      <thead><tr><th>Deployment</th><th>Ready / Desired</th><th>Node Selector</th></tr></thead>
      <tbody id="k8s-tbody"><tr><td colspan="3" style="color:var(--muted);">No live cluster data</td></tr></tbody>
    </table>
  </div>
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
function trigger(name) { post('/api/scenario/' + name); }

function drawChart(history, slo) {
  const svg = document.getElementById('latency-svg');
  const w = 600, h = 180, pad = 28;
  if (!history || history.length === 0) {
    svg.innerHTML = '<text x="300" y="95" fill="#93a3c8" font-size="13" text-anchor="middle">Start agent to stream live latency...</text>';
    return;
  }
  const vals = history.map(p => p.latency_ms);
  const maxV = Math.max(slo * 1.4, ...vals, 150);
  const yFor = v => h - pad - ((v / maxV) * (h - 2 * pad));
  const xFor = i => history.length === 1 ? w / 2 : pad + (i / (history.length - 1)) * (w - 2 * pad);

  const sloY = yFor(slo);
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
    const obs = a.last_observation;
    const det = a.last_detection;
    const rsn = a.last_reasoning;
    const act = a.last_action;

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

    if (obs) {
      const latBadge = document.getElementById('badge-latency');
      latBadge.textContent = `LATENCY: ${obs.latency_ms.toFixed(1)} ms`;
      latBadge.className = 'badge ' + (obs.latency_ms > s.slo_ms ? 'danger' : 'ok');
      document.getElementById('badge-node').textContent = `NODE: ${obs.victim_node || '--'} (${obs.colocated_aggressors || 0} aggr)`;

      document.getElementById('metric-CPU').textContent =
        `Aggressor CPU: ${(obs.cpu?.aggressor_cpu_percent || 0).toFixed(1)}% | PSI: ${(obs.cpu?.pressure_avg10 || 0).toFixed(2)}%`;
      document.getElementById('metric-MEMORY').textContent =
        `Ratio: ${(obs.memory?.aggressor_memory_ratio || 0).toFixed(2)} | PSI: ${(obs.memory?.pressure_avg10 || 0).toFixed(2)}% | MajFaults: ${obs.memory?.victim_major_faults_delta || 0}`;
      document.getElementById('metric-DISK_IO').textContent =
        `${(obs.disk?.aggressor_disk_mb_s || 0).toFixed(1)} MiB/s | ${(obs.disk?.aggressor_iops || 0).toFixed(0)} IOPS | PSI: ${(obs.disk?.pressure_avg10 || 0).toFixed(2)}%`;
      document.getElementById('metric-NETWORK').textContent =
        `${(obs.network?.aggressor_net_mb_s || 0).toFixed(1)} MiB/s | Drops: ${obs.network?.packet_drops_delta || 0}`;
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
      document.getElementById('evidence-list').innerHTML = (rsn.evidence || []).map(e => `<li>${e}</li>`).join('');
    }

    document.getElementById('action-desc').textContent = act ? act.description : 'Action: Monitoring within SLO.';
    [1, 2, 3].forEach(l => {
      document.getElementById('lvl-' + l).className = 'step' + (act && act.level === l ? ' active' : '');
    });

    drawChart(s.history, s.slo_ms);

    document.getElementById('events-box').innerHTML = (s.events || []).map(e =>
      `<div class="ev-row"><span style="color:var(--muted)">${e.time.split(' ')[1]}</span><span class="ev-type ${e.type}">${e.type}</span><span>${e.message}</span></div>`
    ).join('');

    const tbody = document.getElementById('k8s-tbody');
    if (s.deployments && s.deployments.items && s.deployments.items.length) {
      tbody.innerHTML = s.deployments.items.map(d =>
        `<tr><td>${d.name}</td><td>${d.ready} / ${d.desired}</td><td>${JSON.stringify(d.nodeSelector || {})}</td></tr>`
      ).join('');
    } else if (s.mode === 'simulate') {
      tbody.innerHTML = '<tr><td colspan="3" style="color:var(--muted);">Simulation mode active (using SimCluster)</td></tr>';
    }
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
