import os
import sys
import tempfile
import threading
import time
from collections import deque
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONTROLLER_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(CONTROLLER_DIR))

from detector import MultiResourceInterferenceDetector
from reasoner import InterferenceReasoner
from mitigator import MitigationPlanner
from live_monitor import (
    get_all_aggressor_pods,
    collect_multi_resource_observation,
)

HEARTBEAT_PATH = Path(os.getenv("IARM_HEARTBEAT_PATH", str(Path(tempfile.gettempdir()) / "iarm_heartbeat")))


class IARMAgent:
    """
    Single Hybrid Autonomous MAPE-K Agent for Kubernetes Multi-Resource
    Interference Detection, Root-Cause Reasoning, and Escalation Mitigation.
    """

    def __init__(
        self,
        detector=None,
        reasoner=None,
        mitigator=None,
        observation_fn=None,
        verify_grace_windows=3,
        auto_mitigate=True,
    ):
        self.detector = detector or MultiResourceInterferenceDetector()
        self.reasoner = reasoner or InterferenceReasoner()
        self.mitigator = mitigator or MitigationPlanner()
        self.observation_fn = observation_fn or collect_multi_resource_observation
        self.verify_grace_windows = verify_grace_windows
        self.auto_mitigate = auto_mitigate

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread = None

        self.state = "STOPPED"
        self.running = False
        self.mitigation_applied = False
        self.windows_since_mitigation = 0
        self.last_observation = None
        self.last_detection = None
        self.last_reasoning = None
        self.active_culprit_reasoning = None
        self.last_action = None
        self.last_error = None
        self.events = deque(maxlen=200)
        self.window = 0

    def _touch_heartbeat(self):
        try:
            HEARTBEAT_PATH.write_text(str(time.time()), encoding="utf-8")
        except OSError:
            pass

    def log(self, message, event_type="INFO"):
        item = {
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "type": event_type,
            "message": message,
        }
        with self.lock:
            self.events.append(item)
        print(f"[IARM AGENT] {event_type}: {message}", flush=True)

    def status(self):
        with self.lock:
            return {
                "state": self.state,
                "running": self.running,
                "auto_mitigate": self.auto_mitigate,
                "mitigation_applied": self.mitigation_applied,
                "window": self.window,
                "last_observation": self.last_observation,
                "last_detection": self.last_detection,
                "last_reasoning": self.last_reasoning,
                "last_action": self.last_action,
                "last_error": self.last_error,
            }

    def start(self, require_live_pods=True):
        with self.lock:
            if self.running:
                return {"message": "Agent is already running", **self.status()}

            if require_live_pods:
                aggressors = get_all_aggressor_pods()
                if not aggressors:
                    raise RuntimeError(
                        "No running aggressor pods found in namespace."
                    )

            self.detector.positive_streak = 0
            self.mitigator.reset()
            self.stop_event.clear()
            self.mitigation_applied = False
            self.windows_since_mitigation = 0
            self.last_error = None
            self.window = 0
            self.state = "MONITORING"
            self.running = True

            self.thread = threading.Thread(
                target=self._run,
                name="iarm-autonomous-agent",
                daemon=True,
            )
            self.thread.start()

        self.log("Autonomous multi-resource monitoring started", "AGENT_STARTED")
        return self.status()

    def stop(self):
        self.stop_event.set()
        with self.lock:
            self.running = False
            self.state = "STOPPED"
        self.log("Agent stop requested", "AGENT_STOPPED")
        return self.status()

    def step_once(self):
        """Execute one full MAPE-K cycle: Monitor -> Detect -> Reason -> Mitigate/Verify."""
        self._touch_heartbeat()
        observation = self.observation_fn()
        detection = self.detector.evaluate(observation)
        reasoning = self.reasoner.reason(
            observation,
            detection,
            latency_slo_ms=self.detector.latency_slo_ms,
        )

        with self.lock:
            self.window += 1
            self.last_observation = observation
            self.last_detection = detection
            self.last_reasoning = reasoning
            self.last_error = None
            current_window = self.window

        self.log(
            f"Window {current_window}: "
            f"latency={observation['latency_ms']:.2f} ms, "
            f"scores={detection['resource_scores']}, "
            f"primary={detection['primary_resource']}, "
            f"streak={detection['consecutive_positive_windows']}"
        )

        if detection["interference_detected"] and not self.mitigation_applied:
            with self.lock:
                self.state = "INTERFERENCE_DETECTED"
                self.active_culprit_reasoning = reasoning

            self.log(reasoning["summary"], "ROOT_CAUSE_REASONING")
            if self.auto_mitigate:
                action = self.mitigator.execute(reasoning)

                with self.lock:
                    self.mitigation_applied = True
                    self.windows_since_mitigation = 0
                    self.last_action = action
                    self.state = "VERIFYING_RECOVERY"

                self.log(action["description"], "MITIGATION_APPLIED")
            else:
                self.log(
                    "Monitor-only mode: auto-mitigation is OFF (interference remains active).",
                    "MONITOR_ONLY",
                )

        elif self.mitigation_applied:
            if observation["latency_ms"] <= self.detector.latency_slo_ms:
                with self.lock:
                    self.state = "RECOVERED"
                    self.mitigation_applied = False
                    self.windows_since_mitigation = 0
                    self.active_culprit_reasoning = None
                self.mitigator.reset()
                self.log(
                    "Victim latency recovered within SLO.",
                    "RECOVERY_VERIFIED",
                )
            else:
                with self.lock:
                    self.windows_since_mitigation += 1
                    waited = self.windows_since_mitigation
                    self.state = "VERIFYING_RECOVERY"
                    target_reasoning = (
                        reasoning
                        if reasoning.get("has_root_cause")
                        else self.active_culprit_reasoning
                    )

                # Escalation fallback if previous mitigation did not restore SLO
                if waited >= self.verify_grace_windows and target_reasoning:
                    self.log(
                        f"SLO still violated after {waited} windows; escalating mitigation.",
                        "FALLBACK_ESCALATION",
                    )
                    action = self.mitigator.execute(target_reasoning)
                    with self.lock:
                        self.windows_since_mitigation = 0
                        self.last_action = action
                    self.log(action["description"], "MITIGATION_APPLIED")

        return self.status()

    def _run(self):
        self.log("Multi-resource agent control loop is active")

        while not self.stop_event.is_set():
            try:
                self.step_once()
            except Exception as exc:
                with self.lock:
                    self.last_error = str(exc)
                    if self.running:
                        self.state = "ERROR"
                self.log(str(exc), "ERROR")

            self.stop_event.wait(2)

        with self.lock:
            self.running = False
            if self.state != "STOPPED":
                self.state = "STOPPED"

    def get_events(self):
        with self.lock:
            return list(self.events)


agent = IARMAgent()


if __name__ == "__main__":
    print("Starting IARM Autonomous Multi-Resource Agent (Ctrl+C to stop)...")
    agent.start(require_live_pods=False)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        agent.stop()
