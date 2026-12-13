class CPUInterferenceDetector:
    """
    Detect sustained CPU interference using application latency,
    aggressor CPU utilization and workload co-location.
    CPU pressure is retained as supporting telemetry.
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

        positive = (
            checks["latency_violation"]
            and checks["aggressor_cpu_high"]
            and checks["workloads_colocated"]
        )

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


class MultiResourceInterferenceDetector:
    """
    Detect sustained multi-resource interference across CPU, Memory,
    Disk I/O (synchronous bandwidth/IOPS), and Network bandwidth, and
    identify the dominant bottleneck resource(s).
    """

    RESOURCES = ("CPU", "MEMORY", "DISK_IO", "NETWORK")

    def __init__(
        self,
        latency_slo_ms=120.0,
        consecutive_windows=3,
        cpu_percent_threshold=50.0,
        cpu_pressure_threshold=10.0,
        memory_ratio_threshold=0.75,
        memory_pressure_threshold=5.0,
        memory_majfault_threshold=5,
        disk_mb_s_threshold=15.0,
        disk_iops_threshold=200.0,
        disk_pressure_threshold=5.0,
        network_mb_s_threshold=20.0,
        network_drop_threshold=1,
    ):
        self.latency_slo_ms = latency_slo_ms
        self.consecutive_windows = consecutive_windows
        self.thresholds = {
            "cpu_percent": cpu_percent_threshold,
            "cpu_pressure": cpu_pressure_threshold,
            "memory_ratio": memory_ratio_threshold,
            "memory_pressure": memory_pressure_threshold,
            "memory_majfault": memory_majfault_threshold,
            "disk_mb_s": disk_mb_s_threshold,
            "disk_iops": disk_iops_threshold,
            "disk_pressure": disk_pressure_threshold,
            "network_mb_s": network_mb_s_threshold,
            "network_drops": network_drop_threshold,
        }
        self.positive_streak = 0

    def _score_resources(self, observation):
        cpu_obs = observation.get("cpu", {})
        mem_obs = observation.get("memory", {})
        disk_obs = observation.get("disk", {})
        net_obs = observation.get("network", {})

        # Support flat fallback keys for convenience
        aggr_cpu = cpu_obs.get(
            "aggressor_cpu_percent",
            observation.get("aggressor_cpu_percent", 0.0),
        )
        cpu_psi = cpu_obs.get(
            "pressure_avg10",
            observation.get("cpu_pressure_some_avg10", 0.0),
        )
        cpu_score = max(
            aggr_cpu / self.thresholds["cpu_percent"],
            cpu_psi / self.thresholds["cpu_pressure"],
        )

        mem_ratio = mem_obs.get("aggressor_memory_ratio", 0.0)
        mem_psi = mem_obs.get("pressure_avg10", 0.0)
        mem_faults = mem_obs.get("victim_major_faults_delta", 0)
        mem_score = max(
            mem_ratio / self.thresholds["memory_ratio"],
            mem_psi / self.thresholds["memory_pressure"],
            mem_faults / max(1, self.thresholds["memory_majfault"]),
        )

        disk_mb_s = disk_obs.get("aggressor_disk_mb_s", 0.0)
        disk_iops = disk_obs.get("aggressor_iops", 0.0)
        disk_psi = disk_obs.get("pressure_avg10", 0.0)
        disk_score = max(
            disk_mb_s / self.thresholds["disk_mb_s"],
            disk_iops / self.thresholds["disk_iops"],
            disk_psi / self.thresholds["disk_pressure"],
        )

        net_mb_s = net_obs.get("aggressor_net_mb_s", 0.0)
        net_drops = net_obs.get("packet_drops_delta", 0)
        net_score = max(
            net_mb_s / self.thresholds["network_mb_s"],
            net_drops / max(1, self.thresholds["network_drops"]),
        )

        return {
            "CPU": round(cpu_score, 3),
            "MEMORY": round(mem_score, 3),
            "DISK_IO": round(disk_score, 3),
            "NETWORK": round(net_score, 3),
        }

    def evaluate(self, observation):
        if "latency_ms" not in observation or "colocated" not in observation:
            raise ValueError(
                "Observation must include 'latency_ms' and 'colocated'."
            )

        latency_violation = observation["latency_ms"] > self.latency_slo_ms
        colocated = bool(observation["colocated"])
        scores = self._score_resources(observation)

        active_bottlenecks = [
            res for res, score in sorted(
                scores.items(), key=lambda item: item[1], reverse=True
            )
            if score >= 1.0
        ]

        if not active_bottlenecks:
            primary_resource = "NONE"
        elif len(active_bottlenecks) == 1:
            primary_resource = active_bottlenecks[0]
        else:
            # Dominant resource if clearly ahead (>= 1.25x runner-up), else MULTI_RESOURCE
            top_res, runner_up = active_bottlenecks[0], active_bottlenecks[1]
            if scores[top_res] >= 1.25 * scores[runner_up]:
                primary_resource = top_res
            else:
                primary_resource = "MULTI_RESOURCE"

        positive = latency_violation and colocated and len(active_bottlenecks) > 0

        if positive:
            self.positive_streak += 1
        else:
            self.positive_streak = 0

        detected = self.positive_streak >= self.consecutive_windows

        if not detected:
            status = "NORMAL_OR_INSUFFICIENT_EVIDENCE"
        elif primary_resource == "MULTI_RESOURCE":
            status = "MULTI_RESOURCE_INTERFERENCE"
        else:
            status = f"{primary_resource}_INTERFERENCE"

        return {
            "interference_detected": detected,
            "status": status,
            "primary_resource": primary_resource if detected else "NONE",
            "active_bottlenecks": active_bottlenecks if detected else [],
            "resource_scores": scores,
            "checks": {
                "latency_violation": latency_violation,
                "workloads_colocated": colocated,
                "resource_contention_found": len(active_bottlenecks) > 0,
            },
            "consecutive_positive_windows": self.positive_streak,
            "required_windows": self.consecutive_windows,
        }


if __name__ == "__main__":
    detector = CPUInterferenceDetector()
    sample = {
        "latency_ms": 250.0,
        "cpu_pressure_some_avg10": 2.0,
        "aggressor_cpu_percent": 80.0,
        "colocated": True,
    }
    for i in range(3):
        print(f"Window {i + 1}: {detector.evaluate(sample)}")
