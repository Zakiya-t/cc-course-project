"""
Dynamic multi-resource Kubernetes mitigator with 3-level fallback escalation:
  Level 1: Resource-specific optimization (throttle / cap offending resource)
  Level 2: Node isolation / reschedule culprit away from victim's node
  Level 3: Priority-based replica scale-down / load shedding
"""

import json
import subprocess


class KubectlExecutor:
    """Thin wrapper around kubectl for real Kubernetes cluster actions."""

    def __init__(self, namespace="iarm-workloads"):
        self.namespace = namespace

    def run(self, *args):
        result = subprocess.run(
            ["kubectl", *args],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or "kubectl command failed")
        return result.stdout.strip()

    def get_deployment(self, name):
        out = self.run("get", "deployment", name, "-n", self.namespace, "-o", "json")
        return json.loads(out)

    def patch_deployment(self, name, patch_obj):
        self.run(
            "patch",
            "deployment",
            name,
            "-n",
            self.namespace,
            "--type=strategic",
            "-p",
            json.dumps(patch_obj),
        )
        self.run(
            "rollout",
            "status",
            f"deployment/{name}",
            "-n",
            self.namespace,
            "--timeout=120s",
        )

    def scale_deployment(self, name, replicas):
        self.run(
            "scale",
            f"deployment/{name}",
            "-n",
            self.namespace,
            f"--replicas={replicas}",
        )
        self.run(
            "rollout",
            "status",
            f"deployment/{name}",
            "-n",
            self.namespace,
            "--timeout=120s",
        )


class MitigationPlanner:
    """
    Chooses and executes resource-specific mitigations based on the reasoned
    root cause, and escalates automatically if victim SLO fails to recover.
    """

    def __init__(self, executor=None, alternate_node_label=None):
        self.executor = executor or KubectlExecutor()
        self.alternate_node_label = alternate_node_label or {"iarm.dev/worker": "one"}
        self.escalation_history = {}

    def _next_level(self, deployment):
        current = self.escalation_history.get(deployment, 0)
        nxt = min(3, current + 1)
        self.escalation_history[deployment] = nxt
        return nxt

    def reset(self, deployment=None):
        if deployment is None:
            self.escalation_history.clear()
        else:
            self.escalation_history.pop(deployment, None)

    def plan_action(self, reasoning, current_replicas=1, container_name=None):
        deployment = reasoning.get("culprit_deployment") or "ledger-analytics-service"
        resource = reasoning.get("primary_resource", "CPU")
        level = self._next_level(deployment)

        if not container_name:
            container_name = deployment.replace("iarm-", "")

        if level == 1:
            return self._plan_level_1(deployment, container_name, resource, current_replicas)
        if level == 2:
            return {
                "level": 2,
                "strategy": "NODE_ISOLATION_RESCHEDULE",
                "deployment": deployment,
                "resource": resource,
                "description": (
                    f"Fallback Level 2: Reschedule '{deployment}' off victim node "
                    f"using nodeSelector {self.alternate_node_label}."
                ),
                "patch": {
                    "spec": {
                        "template": {
                            "spec": {
                                "nodeSelector": self.alternate_node_label
                            }
                        }
                    }
                },
            }

        target_replicas = max(1, current_replicas // 3) if current_replicas > 3 else 0
        return {
            "level": 3,
            "strategy": "PRIORITY_SCALE_DOWN",
            "deployment": deployment,
            "resource": resource,
            "target_replicas": target_replicas,
            "description": (
                f"Fallback Level 3: Scale low-priority '{deployment}' from "
                f"{current_replicas} to {target_replicas} replicas to protect victim SLO."
            ),
        }

    def _plan_level_1(self, deployment, container_name, resource, current_replicas):
        if resource == "CPU":
            return {
                "level": 1,
                "strategy": "CPU_QUOTA_THROTTLE",
                "deployment": deployment,
                "resource": resource,
                "description": (
                    f"Level 1 (CPU): Gracefully throttle '{deployment}' CPU limit to 500m "
                    f"(requests 150m) so batch continues without starving Victim."
                ),
                "patch": {
                    "spec": {
                        "template": {
                            "spec": {
                                "containers": [
                                    {
                                        "name": container_name,
                                        "resources": {
                                            "requests": {"cpu": "150m"},
                                            "limits": {"cpu": "500m"},
                                        },
                                    }
                                ]
                            }
                        }
                    }
                },
            }

        if resource == "MEMORY":
            target_replicas = max(1, current_replicas // 2)
            return {
                "level": 1,
                "strategy": "MEMORY_CAP_AND_REDUCE",
                "deployment": deployment,
                "resource": resource,
                "target_replicas": target_replicas,
                "description": (
                    f"Level 1 (Memory): Cap '{deployment}' memory limit to 160Mi "
                    f"and reduce replicas to {target_replicas} to stop page-reclaim thrashing."
                ),
                "patch": {
                    "spec": {
                        "replicas": target_replicas,
                        "template": {
                            "spec": {
                                "containers": [
                                    {
                                        "name": container_name,
                                        "resources": {
                                            "requests": {"memory": "128Mi"},
                                            "limits": {"memory": "160Mi"},
                                        },
                                    }
                                ]
                            }
                        },
                    }
                },
            }

        if resource == "DISK_IO":
            target_replicas = max(1, current_replicas // 2)
            return {
                "level": 1,
                "strategy": "DISK_IO_ISOLATE_AND_THROTTLE",
                "deployment": deployment,
                "resource": resource,
                "target_replicas": target_replicas,
                "description": (
                    f"Level 1 (Disk I/O): Reduce synchronous I/O queue saturation by "
                    f"throttling '{deployment}' to {target_replicas} replicas and capping CPU/IO rate."
                ),
                "patch": {
                    "spec": {
                        "replicas": target_replicas,
                        "template": {
                            "spec": {
                                "containers": [
                                    {
                                        "name": container_name,
                                        "resources": {
                                            "limits": {"cpu": "250m"}
                                        },
                                    }
                                ]
                            }
                        },
                    }
                },
            }

        if resource == "NETWORK":
            return {
                "level": 1,
                "strategy": "NETWORK_BANDWIDTH_CAP",
                "deployment": deployment,
                "resource": resource,
                "description": (
                    f"Level 1 (Network): Cap '{deployment}' egress/ingress bandwidth "
                    f"to 10M via Kubernetes CNI bandwidth annotation."
                ),
                "patch": {
                    "spec": {
                        "template": {
                            "metadata": {
                                "annotations": {
                                    "kubernetes.io/egress-bandwidth": "10M",
                                    "kubernetes.io/ingress-bandwidth": "10M",
                                }
                            }
                        }
                    }
                },
            }

        # MULTI_RESOURCE: isolate and scale down simultaneously
        target_replicas = max(1, current_replicas // 2)
        return {
            "level": 1,
            "strategy": "MULTI_RESOURCE_THROTTLE",
            "deployment": deployment,
            "resource": resource,
            "target_replicas": target_replicas,
            "description": (
                f"Level 1 (Multi-Resource): Throttle CPU/memory limits and halve "
                f"replicas of '{deployment}' to {target_replicas}."
            ),
            "patch": {
                "spec": {
                    "replicas": target_replicas,
                    "template": {
                        "spec": {
                            "containers": [
                                {
                                    "name": container_name,
                                    "resources": {
                                        "limits": {"cpu": "250m", "memory": "160Mi"}
                                    },
                                }
                            ]
                        }
                    },
                }
            },
        }

    def execute(self, reasoning):
        deployment = reasoning.get("culprit_deployment") or "ledger-analytics-service"
        dep_obj = self.executor.get_deployment(deployment)
        current_replicas = dep_obj.get("spec", {}).get("replicas", 1)
        containers = (
            dep_obj.get("spec", {})
            .get("template", {})
            .get("spec", {})
            .get("containers", [])
        )
        container_name = containers[0]["name"] if containers else None

        action = self.plan_action(
            reasoning,
            current_replicas=current_replicas,
            container_name=container_name,
        )

        if "patch" in action:
            self.executor.patch_deployment(deployment, action["patch"])
        elif "target_replicas" in action:
            self.executor.scale_deployment(deployment, action["target_replicas"])

        return action
