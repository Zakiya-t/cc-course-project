import unittest
from detector import CPUInterferenceDetector, MultiResourceInterferenceDetector
from reasoner import InterferenceReasoner
from mitigator import MitigationPlanner
from agent import IARMAgent
from dashboard import DashboardController, api_agent_start, api_agent_stop, api_status, index


class FakeExecutor:
    def __init__(self, replicas=12):
        self.replicas = replicas
        self.actions = []

    def get_deployment(self, name):
        return {
            "spec": {
                "replicas": self.replicas,
                "template": {
                    "spec": {
                        "containers": [{"name": name.replace("iarm-", "")}]
                    }
                },
            }
        }

    def patch_deployment(self, name, patch_obj):
        self.actions.append(("patch", name, patch_obj))

    def scale_deployment(self, name, replicas):
        self.replicas = replicas
        self.actions.append(("scale", name, replicas))


class TestCPUInterferenceDetector(unittest.TestCase):

    def setUp(self):
        self.detector = CPUInterferenceDetector()

    def observation(self, bad=True):
        if bad:
            return {
                "latency_ms": 250.0,
                "cpu_pressure_some_avg10": 35.0,
                "aggressor_cpu_percent": 80.0,
                "colocated": True,
            }

        return {
            "latency_ms": 70.0,
            "cpu_pressure_some_avg10": 0.5,
            "aggressor_cpu_percent": 10.0,
            "colocated": True,
        }

    def test_normal_conditions(self):
        result = self.detector.evaluate(self.observation(False))
        self.assertFalse(result["interference_detected"])

    def test_detection_after_three_windows(self):
        self.detector.evaluate(self.observation())
        self.detector.evaluate(self.observation())
        result = self.detector.evaluate(self.observation())
        self.assertTrue(result["interference_detected"])

    def test_normal_window_resets_sequence(self):
        self.detector.evaluate(self.observation())
        self.detector.evaluate(self.observation())

        result = self.detector.evaluate(self.observation(False))
        self.assertFalse(result["interference_detected"])
        self.assertEqual(result["consecutive_positive_windows"], 0)

        self.detector.evaluate(self.observation())
        self.detector.evaluate(self.observation())
        result = self.detector.evaluate(self.observation())
        self.assertTrue(result["interference_detected"])


class TestMultiResourcePipeline(unittest.TestCase):

    def _obs(self, latency=50.0, cpu=5.0, mem_ratio=0.2, mem_psi=0.0, disk_mb=0.5, disk_psi=0.0, net_mb=0.5, culprit="iarm-cpu-aggressor"):
        return {
            "latency_ms": latency,
            "colocated": True,
            "victim_node": "iarm-worker2",
            "colocated_aggressors": 8,
            "cpu": {"aggressor_cpu_percent": cpu, "pressure_avg10": 1.0},
            "memory": {"aggressor_memory_ratio": mem_ratio, "pressure_avg10": mem_psi, "victim_major_faults_delta": 0},
            "disk": {"aggressor_disk_mb_s": disk_mb, "aggressor_iops": disk_mb * 20, "pressure_avg10": disk_psi},
            "network": {"aggressor_net_mb_s": net_mb, "packet_drops_delta": 0},
            "aggressor_profiles": [
                {
                    "deployment": culprit,
                    "colocated_count": 8,
                    "cpu_percent": cpu,
                    "memory_ratio": mem_ratio,
                    "disk_mb_s": disk_mb,
                    "net_mb_s": net_mb,
                }
            ],
        }

    def test_detects_and_reasons_memory_interference(self):
        detector = MultiResourceInterferenceDetector()
        reasoner = InterferenceReasoner()
        obs = self._obs(latency=210.0, mem_ratio=0.95, mem_psi=15.0, culprit="iarm-memory-aggressor")
        for _ in range(3):
            res = detector.evaluate(obs)
        self.assertTrue(res["interference_detected"])
        self.assertEqual(res["primary_resource"], "MEMORY")

        diag = reasoner.reason(obs, res)
        self.assertEqual(diag["culprit_deployment"], "iarm-memory-aggressor")
        self.assertIn("MEMORY", diag["summary"])

    def test_detects_disk_io_interference(self):
        detector = MultiResourceInterferenceDetector()
        obs = self._obs(latency=240.0, disk_mb=60.0, disk_psi=18.0, culprit="iarm-disk-aggressor")
        for _ in range(3):
            res = detector.evaluate(obs)
        self.assertTrue(res["interference_detected"])
        self.assertEqual(res["primary_resource"], "DISK_IO")

    def test_detects_network_interference(self):
        detector = MultiResourceInterferenceDetector()
        obs = self._obs(latency=190.0, net_mb=85.0, culprit="iarm-network-aggressor")
        for _ in range(3):
            res = detector.evaluate(obs)
        self.assertTrue(res["interference_detected"])
        self.assertEqual(res["primary_resource"], "NETWORK")

    def test_reasoner_llm_failure_falls_back_cleanly(self):
        def broken_llm(_payload):
            raise RuntimeError("API timeout")

        detector = MultiResourceInterferenceDetector(consecutive_windows=1)
        reasoner = InterferenceReasoner(llm_explainer=broken_llm)
        obs = self._obs(latency=220.0, cpu=300.0)
        res = detector.evaluate(obs)
        diag = reasoner.reason(obs, res)
        self.assertEqual(diag["reasoning_mode"], "deterministic_fallback")
        self.assertTrue(diag["has_root_cause"])

    def test_mitigator_escalation_ladder_and_agent_recovery(self):
        executor = FakeExecutor(replicas=12)
        mitigator = MitigationPlanner(executor=executor)
        detector = MultiResourceInterferenceDetector(consecutive_windows=2)

        # Sequence: 2 bad windows -> Level 1 mitigation -> 2 still-bad windows -> Level 2 fallback -> recovery
        timeline = [
            self._obs(latency=240.0, disk_mb=55.0, disk_psi=14.0, culprit="iarm-disk-aggressor"),
            self._obs(latency=245.0, disk_mb=58.0, disk_psi=15.0, culprit="iarm-disk-aggressor"),
            self._obs(latency=200.0, disk_mb=35.0, disk_psi=9.0, culprit="iarm-disk-aggressor"),
            self._obs(latency=195.0, disk_mb=34.0, disk_psi=9.0, culprit="iarm-disk-aggressor"),
            self._obs(latency=55.0, disk_mb=1.0, disk_psi=0.0, culprit="iarm-disk-aggressor"),
        ]
        idx = {"i": 0}

        def next_obs():
            val = timeline[idx["i"]]
            idx["i"] += 1
            return val

        agent = IARMAgent(
            detector=detector,
            mitigator=mitigator,
            observation_fn=next_obs,
            verify_grace_windows=2,
        )

        agent.step_once()
        status = agent.step_once()
        self.assertEqual(status["last_action"]["level"], 1)

        agent.step_once()
        status = agent.step_once()
        self.assertEqual(status["last_action"]["level"], 2)
        self.assertEqual(status["last_action"]["strategy"], "NODE_ISOLATION_RESCHEDULE")

        status = agent.step_once()
        self.assertEqual(status["state"], "RECOVERED")


class TestDashboardAPI(unittest.TestCase):

    def test_dashboard_html_and_simulation_lifecycle(self):
        html = index()
        self.assertIn("IARM: Interference-Aware Multi-Resource Optimization Agent", html)

        dc = DashboardController()
        st = dc.start_agent(mode="simulate")
        self.assertEqual(st["mode"], "simulate")
        self.assertTrue(st["agent"]["running"])

        trig = dc.trigger_scenario("disk")
        self.assertIn("DISK", trig["last_trigger_message"])
        stopped = dc.stop_agent()
        self.assertFalse(stopped["agent"]["running"])

        # Verify FastAPI route callables
        self.assertIn("agent", api_status())
        sim_res = api_agent_start(mode="simulate")
        self.assertEqual(sim_res["mode"], "simulate")
        api_agent_stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
