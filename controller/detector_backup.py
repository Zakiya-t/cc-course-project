class CPUInterferenceDetector:
    """
    Detect sustained CPU interference using latency,
    CPU pressure, aggressor utilization and co-location.
    """

    def __init__(
        self,
        latency_slo_ms=120.0,
        pressure_threshold=10.0,
        aggressor_cpu_threshold=50.0,
        consecutive_windows=3,
    ):
        self.latency_slo_ms = latency_slo_ms
        self.pressure_threshold = pressure_threshold
        self.aggressor_cpu_threshold = aggressor_cpu_threshold
        self.consecutive_windows = consecutive_windows
        self.positive_streak = 0

    def evaluate(self, observation):
        required = {
            "latency_ms",
            "cpu_pressure_some_avg10",
            "aggressor_cpu_percent",
            "colocated",
        }

        missing = required - observation.keys()
        if missing:
            raise ValueError(
                f"Missing observation fields: {sorted(missing)}"
            )

        checks = {
            "latency_violation":
                observation["latency_ms"] > self.latency_slo_ms,
            "cpu_pressure_high":
                observation["cpu_pressure_some_avg10"]
                >= self.pressure_threshold,
            "aggressor_cpu_high":
                observation["aggressor_cpu_percent"]
                >= self.aggressor_cpu_threshold,
            "workloads_colocated":
                bool(observation["colocated"]),
        }

        positive = all(checks.values())

        if positive:
            self.positive_streak += 1
        else:
            self.positive_streak = 0

        detected = (
            self.positive_streak >= self.consecutive_windows
        )

        return {
            "interference_detected": detected,
            "status": (
                "CPU_INTERFERENCE"
                if detected else "NORMAL_OR_INSUFFICIENT_EVIDENCE"
            ),
            "checks": checks,
            "consecutive_positive_windows": self.positive_streak,
            "required_windows": self.consecutive_windows,
        }


if __name__ == "__main__":
    detector = CPUInterferenceDetector()

    sample = {
        "latency_ms": 250.0,
        "cpu_pressure_some_avg10": 35.0,
        "aggressor_cpu_percent": 80.0,
        "colocated": True,
    }

    for i in range(3):
        print(f"Window {i + 1}: {detector.evaluate(sample)}")
