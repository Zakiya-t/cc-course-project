"""
Root-cause reasoning engine for multi-resource Kubernetes interference.
Provides a deterministic, zero-dependency rule-based reasoner with an
optional LLM explainer hook that automatically falls back to deterministic
reasoning on timeout or error.
"""

from typing import Callable, Optional


MECHANISM_DESCRIPTIONS = {
    "CPU": "CFS runqueue contention / CPU share starvation",
    "MEMORY": "memory pressure, page-cache eviction, and major page-fault thrashing",
    "DISK_IO": "synchronous block device I/O bandwidth and IOPS queue saturation",
    "NETWORK": "shared node network interface bandwidth saturation and queueing delay",
    "MULTI_RESOURCE": "simultaneous multi-resource contention across co-located workloads",
}

RESOURCE_TO_PROFILE_KEY = {
    "CPU": "cpu_percent",
    "MEMORY": "memory_ratio",
    "DISK_IO": "disk_mb_s",
    "NETWORK": "net_mb_s",
}


class InterferenceReasoner:
    """Explain WHY victim performance degraded and WHICH workload caused it."""

    def __init__(self, llm_explainer: Optional[Callable[[dict], str]] = None):
        self.llm_explainer = llm_explainer

    def _identify_culprits(self, observation, primary_resource, active_bottlenecks):
        profiles = observation.get("aggressor_profiles", [])
        if not profiles:
            return []

        target_res = (
            active_bottlenecks[0]
            if primary_resource == "MULTI_RESOURCE" and active_bottlenecks
            else primary_resource
        )
        metric_key = RESOURCE_TO_PROFILE_KEY.get(target_res, "cpu_percent")

        colocated_profiles = [
            p for p in profiles if p.get("colocated_count", 0) > 0
        ]
        ranked = sorted(
            colocated_profiles or profiles,
            key=lambda p: p.get(metric_key, 0.0),
            reverse=True,
        )
        return ranked

    def _build_evidence_lines(self, observation, detection):
        cpu = observation.get("cpu", {})
        mem = observation.get("memory", {})
        disk = observation.get("disk", {})
        net = observation.get("network", {})
        scores = detection.get("resource_scores", {})

        return [
            (
                f"CPU (score={scores.get('CPU', 0.0):.2f}): "
                f"aggressor_cpu={cpu.get('aggressor_cpu_percent', 0.0):.1f}%, "
                f"victim_cpu_psi_avg10={cpu.get('pressure_avg10', 0.0):.2f}%"
            ),
            (
                f"Memory (score={scores.get('MEMORY', 0.0):.2f}): "
                f"aggressor_mem_ratio={mem.get('aggressor_memory_ratio', 0.0):.2f}, "
                f"victim_mem_psi_avg10={mem.get('pressure_avg10', 0.0):.2f}%, "
                f"victim_majfault_delta={mem.get('victim_major_faults_delta', 0)}"
            ),
            (
                f"Disk I/O (score={scores.get('DISK_IO', 0.0):.2f}): "
                f"aggressor_disk={disk.get('aggressor_disk_mb_s', 0.0):.2f} MiB/s, "
                f"iops={disk.get('aggressor_iops', 0.0):.1f}/s, "
                f"victim_io_psi_avg10={disk.get('pressure_avg10', 0.0):.2f}%"
            ),
            (
                f"Network (score={scores.get('NETWORK', 0.0):.2f}): "
                f"aggressor_net={net.get('aggressor_net_mb_s', 0.0):.2f} MiB/s, "
                f"drops_delta={net.get('packet_drops_delta', 0)}"
            ),
        ]

    def reason(self, observation, detection, latency_slo_ms=120.0):
        if not detection.get("interference_detected"):
            return {
                "has_root_cause": False,
                "primary_resource": "NONE",
                "culprit_deployment": None,
                "mechanism": "Normal operation within SLO",
                "summary": (
                    f"Victim latency ({observation['latency_ms']:.1f} ms) is within "
                    f"normal bounds or lacks sustained co-located contention."
                ),
                "evidence": self._build_evidence_lines(observation, detection),
                "confidence": 1.0,
                "reasoning_mode": "deterministic",
            }

        primary = detection["primary_resource"]
        active = detection.get("active_bottlenecks", [])
        scores = detection.get("resource_scores", {})
        victim_node = observation.get("victim_node", "unknown-node")
        latency = observation["latency_ms"]

        ranked_culprits = self._identify_culprits(observation, primary, active)
        top_culprit = ranked_culprits[0] if ranked_culprits else None
        culprit_name = (
            top_culprit["deployment"]
            if top_culprit
            else "co-located aggressor workload"
        )
        colocated_count = (
            top_culprit.get("colocated_count", observation.get("colocated_aggressors", 0))
            if top_culprit
            else observation.get("colocated_aggressors", 0)
        )

        mechanism = MECHANISM_DESCRIPTIONS.get(primary, "resource contention")
        top_score = max(scores.values()) if scores else 1.0
        confidence = round(min(0.99, 0.65 + 0.15 * min(top_score, 2.0)), 2)

        bottleneck_text = ", ".join(active) if active else primary
        summary = (
            f"Victim latency breached SLO ({latency:.1f} ms > {latency_slo_ms:.1f} ms) "
            f"on node '{victim_node}' due to {primary} interference ({mechanism}). "
            f"Root cause: {colocated_count} co-located replica(s) of '{culprit_name}' "
            f"saturated [{bottleneck_text}]."
        )

        result = {
            "has_root_cause": True,
            "primary_resource": primary,
            "active_bottlenecks": active,
            "culprit_deployment": top_culprit["deployment"] if top_culprit else None,
            "culprit_node": victim_node,
            "mechanism": mechanism,
            "summary": summary,
            "evidence": self._build_evidence_lines(observation, detection),
            "confidence": confidence,
            "reasoning_mode": "deterministic",
        }

        # Optional hybrid LLM refinement with guaranteed deterministic fallback
        if self.llm_explainer is not None:
            try:
                llm_text = self.llm_explainer(
                    {
                        "observation": observation,
                        "detection": detection,
                        "deterministic_summary": summary,
                    }
                )
                if llm_text and isinstance(llm_text, str):
                    result["llm_explanation"] = llm_text.strip()
                    result["reasoning_mode"] = "hybrid_llm"
            except Exception as exc:
                result["llm_fallback_reason"] = str(exc)
                result["reasoning_mode"] = "deterministic_fallback"

        return result
