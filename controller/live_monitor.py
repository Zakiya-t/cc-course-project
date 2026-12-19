import csv
import json
import statistics
import subprocess
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from detector import CPUInterferenceDetector

NAMESPACE = "iarm-workloads"
VICTIM_SELECTOR = "app=iarm-victim"
GATEWAY_SELECTOR = "iarm.dev/entry=gateway"
FOREGROUND_SELECTOR = "iarm.dev/role=foreground"
BATCHABLE_SELECTOR = "iarm.dev/tier=batchable"
AGGRESSOR_SELECTOR = "app=iarm-cpu-aggressor"
MULTI_AGGRESSOR_SELECTOR = "iarm.dev/role=aggressor"
VICTIM_URL = "http://localhost:8000/work?iterations=1000000"
MULTI_VICTIM_URL = "http://localhost:8000/api/products?limit=25"

SAMPLE_INTERVAL = 3
LATENCY_SAMPLES = 3
MIN_COVERAGE = 0.80

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)
CSV_PATH = RESULTS / "live_cpu_monitor.csv"

MULTI_CGROUP_CMD = """
echo __CPU__
cat /sys/fs/cgroup/cpu.stat 2>/dev/null || true
echo __CPU_PSI__
cat /sys/fs/cgroup/cpu.pressure 2>/dev/null || true
echo __MEMORY__
cat /sys/fs/cgroup/memory.current 2>/dev/null || echo 0
cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max
echo __MEM_STAT__
grep -E '^(pgfault|pgmajfault) ' /sys/fs/cgroup/memory.stat 2>/dev/null || true
echo __MEM_PSI__
cat /sys/fs/cgroup/memory.pressure 2>/dev/null || true
echo __IO__
cat /sys/fs/cgroup/io.stat 2>/dev/null || true
echo __IO_PSI__
cat /sys/fs/cgroup/io.pressure 2>/dev/null || true
echo __NET__
cat /proc/net/dev 2>/dev/null || true
"""


def kubectl(*args):
    result = subprocess.run(
        ["kubectl", *args],
        capture_output=True,
        text=True,
        timeout=20,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())
    return result.stdout.strip()


def get_pods(selector):
    data = json.loads(kubectl(
        "get", "pods",
        "-n", NAMESPACE,
        "-l", selector,
        "-o", "json",
    ))

    return [
        pod for pod in data["items"]
        if pod["status"].get("phase") == "Running"
        and all(
            container.get("ready", False)
            for container in pod["status"].get("containerStatuses", [])
        )
    ]


def get_all_aggressor_pods():
    """Dynamically discover co-located batchable business services (or legacy aggressors)."""
    by_name = {}
    for selector in (BATCHABLE_SELECTOR, MULTI_AGGRESSOR_SELECTOR, AGGRESSOR_SELECTOR):
        for pod in get_pods(selector):
            by_name[pod["metadata"]["name"]] = pod
    return list(by_name.values())


def get_victim_entry_pods():
    pods = get_pods(GATEWAY_SELECTOR)
    if pods:
        return pods
    return get_pods(VICTIM_SELECTOR)


def get_foreground_pods():
    by_name = {}
    for selector in (FOREGROUND_SELECTOR, VICTIM_SELECTOR):
        for pod in get_pods(selector):
            by_name[pod["metadata"]["name"]] = pod
    return list(by_name.values())


def get_victim_service_name():
    if get_pods(GATEWAY_SELECTOR):
        return "svc/api-gateway"
    return "svc/iarm-victim"


def read_cpu_usage(pod):
    name = pod["metadata"]["name"]
    container = pod["spec"]["containers"][0]["name"]

    before = time.monotonic()

    output = kubectl(
        "exec", name,
        "-n", NAMESPACE,
        "-c", container,
        "--", "cat", "/sys/fs/cgroup/cpu.stat",
    )

    after = time.monotonic()

    values = {}
    for line in output.splitlines():
        parts = line.split()
        if len(parts) == 2:
            values[parts[0]] = int(parts[1])

    if "usage_usec" not in values:
        raise RuntimeError(f"usage_usec missing for {name}")

    return {
        "usage_usec": values["usage_usec"],
        "time": (before + after) / 2,
    }


def _parse_psi_some_avg10(lines):
    for line in lines:
        if line.startswith("some "):
            fields = dict(
                item.split("=")
                for item in line.split()[1:]
                if "=" in item
            )
            if "avg10" in fields:
                return float(fields["avg10"])
    return 0.0


def read_pressure(victim):
    name = victim["metadata"]["name"]
    container = victim["spec"]["containers"][0]["name"]

    output = kubectl(
        "exec", name,
        "-n", NAMESPACE,
        "-c", container,
        "--", "cat", "/sys/fs/cgroup/cpu.pressure",
    )

    for line in output.splitlines():
        if line.startswith("some "):
            fields = dict(
                item.split("=")
                for item in line.split()[1:]
            )
            return float(fields["avg10"])

    raise RuntimeError("CPU some pressure data unavailable")


def read_pod_cgroup_snapshot(pod):
    """Read CPU, Memory, Disk I/O, Network, and PSI counters from one pod."""
    name = pod["metadata"]["name"]
    container = pod["spec"]["containers"][0]["name"]

    before = time.monotonic()
    output = kubectl(
        "exec", name,
        "-n", NAMESPACE,
        "-c", container,
        "--", "sh", "-c", MULTI_CGROUP_CMD,
    )
    after = time.monotonic()

    sections = {}
    current = None
    for raw in output.splitlines():
        line = raw.strip()
        if line.startswith("__") and line.endswith("__"):
            current = line.strip("_")
            sections[current] = []
        elif current is not None and line:
            sections[current].append(line)

    cpu_kv = {}
    for line in sections.get("CPU", []):
        parts = line.split()
        if len(parts) == 2:
            cpu_kv[parts[0]] = int(parts[1])

    mem_lines = sections.get("MEMORY", [])
    mem_current = int(mem_lines[0]) if len(mem_lines) >= 1 and mem_lines[0].isdigit() else 0
    mem_max = (
        int(mem_lines[1])
        if len(mem_lines) >= 2 and mem_lines[1].isdigit()
        else None
    )

    mem_stat = {}
    for line in sections.get("MEM_STAT", []):
        parts = line.split()
        if len(parts) == 2:
            mem_stat[parts[0]] = int(parts[1])

    io_bytes = 0
    io_ops = 0
    for line in sections.get("IO", []):
        for item in line.split()[1:]:
            if item.startswith("rbytes=") or item.startswith("wbytes="):
                io_bytes += int(item.split("=")[1])
            elif item.startswith("rios=") or item.startswith("wios="):
                io_ops += int(item.split("=")[1])

    net_bytes = 0
    net_drops = 0
    for line in sections.get("NET", []):
        if ":" not in line:
            continue
        iface, vals = line.split(":", 1)
        if iface.strip() == "lo":
            continue
        cols = vals.split()
        if len(cols) >= 12:
            net_bytes += int(cols[0]) + int(cols[8])
            net_drops += int(cols[3]) + int(cols[11])

    return {
        "time": (before + after) / 2,
        "cpu_usage_usec": cpu_kv.get("usage_usec", 0),
        "cpu_psi_avg10": _parse_psi_some_avg10(sections.get("CPU_PSI", [])),
        "mem_current": mem_current,
        "mem_max": mem_max,
        "mem_ratio": (mem_current / mem_max) if mem_max else 0.0,
        "mem_majfault": mem_stat.get("pgmajfault", 0),
        "mem_psi_avg10": _parse_psi_some_avg10(sections.get("MEM_PSI", [])),
        "io_bytes": io_bytes,
        "io_ops": io_ops,
        "io_psi_avg10": _parse_psi_some_avg10(sections.get("IO_PSI", [])),
        "net_bytes": net_bytes,
        "net_drops": net_drops,
    }


def measure_latency(url=VICTIM_URL):
    samples = []

    for _ in range(LATENCY_SAMPLES):
        start = time.perf_counter()

        with urllib.request.urlopen(url, timeout=10) as response:
            body = response.read()
            header_time = response.headers.get("X-Processing-Time-Seconds")

        elapsed_ms = (time.perf_counter() - start) * 1000

        if header_time is None:
            payload = json.loads(body)
            if "processing_time_seconds" not in payload:
                raise RuntimeError("Victim response missing processing time")

        samples.append(elapsed_ms)

    return statistics.median(samples)


def get_colocation(victim, aggressors):
    victim_node = victim["spec"]["nodeName"]

    colocated = [
        pod for pod in aggressors
        if pod["spec"]["nodeName"] == victim_node
    ]

    return victim_node, colocated


def _deployment_name_for_pod(pod):
    labels = pod.get("metadata", {}).get("labels", {})
    if "app" in labels:
        return labels["app"]
    name = pod["metadata"]["name"]
    parts = name.rsplit("-", 2)
    return parts[0] if len(parts) >= 3 else name


def sample_aggressor_cpu():
    first_pods = get_pods(AGGRESSOR_SELECTOR)

    first = {}
    for pod in first_pods:
        name = pod["metadata"]["name"]
        try:
            first[name] = read_cpu_usage(pod)
        except Exception as exc:
            print(f"First sample skipped for {name}: {exc}")

    time.sleep(SAMPLE_INTERVAL)

    second_pods = get_pods(AGGRESSOR_SELECTOR)
    second = {}

    for pod in second_pods:
        name = pod["metadata"]["name"]
        try:
            second[name] = read_cpu_usage(pod)
        except Exception as exc:
            print(f"Second sample skipped for {name}: {exc}")

    matched = set(first) & set(second)
    total = len(first_pods)
    coverage = len(matched) / total if total else 0

    if coverage < MIN_COVERAGE:
        raise RuntimeError(
            f"Insufficient aggressor sample coverage: "
            f"{len(matched)}/{total} ({coverage:.0%})"
        )

    cpu_percent = 0.0

    for name in matched:
        delta = second[name]["usage_usec"] - first[name]["usage_usec"]
        elapsed = second[name]["time"] - first[name]["time"]

        if delta < 0 or elapsed <= 0:
            continue

        cpu_percent += delta / elapsed / 10000

    return cpu_percent, len(matched), total, coverage


def collect_multi_resource_observation(victim_url=MULTI_VICTIM_URL):
    """Collect a unified 4-resource observation dynamically across microservices."""
    victims = get_victim_entry_pods()
    if not victims:
        raise RuntimeError("No running victim/gateway pod found in namespace.")
    victim = victims[0]

    aggressors = get_all_aggressor_pods()
    victim_node, colocated = get_colocation(victim, aggressors)
    fg_pods = [
        p for p in get_foreground_pods()
        if p.get("spec", {}).get("nodeName") == victim_node
    ] or [victim]

    try:
        latency_ms = measure_latency(victim_url)
    except Exception:
        latency_ms = measure_latency(VICTIM_URL)

    def _sample_pod_map(pods):
        results = {}
        if not pods:
            return results
        with ThreadPoolExecutor(max_workers=min(8, len(pods))) as pool:
            futures = {
                pool.submit(read_pod_cgroup_snapshot, pod): pod
                for pod in pods
            }
            for fut, pod in futures.items():
                name = pod["metadata"]["name"]
                try:
                    results[name] = (pod, fut.result())
                except Exception:
                    pass
        return results

    fg_first = _sample_pod_map(fg_pods)
    first = _sample_pod_map(colocated)

    time.sleep(SAMPLE_INTERVAL)

    fg_second = _sample_pod_map(fg_pods)
    second_pods = [
        pod for pod in get_all_aggressor_pods()
        if pod["metadata"]["name"] in first
    ]
    second_raw = _sample_pod_map(second_pods)
    second = {name: snap for name, (_pod, snap) in second_raw.items()}

    total_cpu_pct = 0.0
    max_mem_ratio = 0.0
    total_disk_mb_s = 0.0
    total_disk_iops = 0.0
    total_net_mb_s = 0.0

    # Aggregate Victim metrics, PSI & faults across all foreground microservice pods on victim_node
    max_cpu_psi = 0.0
    max_mem_psi = 0.0
    max_io_psi = 0.0
    fg_majfault_delta = 0
    total_net_drops = 0
    fg_cpu_pct = 0.0
    fg_mem_ratio = 0.0
    fg_disk_mb_s = 0.0
    fg_net_mb_s = 0.0

    for name, (_p, s2) in fg_second.items():
        max_cpu_psi = max(max_cpu_psi, s2["cpu_psi_avg10"])
        max_mem_psi = max(max_mem_psi, s2["mem_psi_avg10"])
        max_io_psi = max(max_io_psi, s2["io_psi_avg10"])
        fg_mem_ratio = max(fg_mem_ratio, s2["mem_ratio"])
        if name in fg_first:
            s1 = fg_first[name][1]
            fg_elapsed = s2["time"] - s1["time"]
            if fg_elapsed > 0:
                fg_cpu_pct += max(0.0, (s2["cpu_usage_usec"] - s1["cpu_usage_usec"]) / fg_elapsed / 10000.0)
                fg_disk_mb_s += max(0.0, (s2["io_bytes"] - s1["io_bytes"]) / fg_elapsed / (1024 * 1024))
                fg_net_mb_s += max(0.0, (s2["net_bytes"] - s1["net_bytes"]) / fg_elapsed / (1024 * 1024))
            fg_majfault_delta += max(0, s2["mem_majfault"] - s1["mem_majfault"])
            total_net_drops += max(0, s2["net_drops"] - s1["net_drops"])

    by_deployment = {}
    for name, (pod, s1) in first.items():
        if name not in second:
            continue
        s2 = second[name]
        elapsed = s2["time"] - s1["time"]
        if elapsed <= 0:
            continue

        cpu_pct = max(0.0, (s2["cpu_usage_usec"] - s1["cpu_usage_usec"]) / elapsed / 10000.0)
        disk_mb_s = max(0.0, (s2["io_bytes"] - s1["io_bytes"]) / elapsed / (1024 * 1024))
        disk_iops = max(0.0, (s2["io_ops"] - s1["io_ops"]) / elapsed)
        net_mb_s = max(0.0, (s2["net_bytes"] - s1["net_bytes"]) / elapsed / (1024 * 1024))
        mem_ratio = s2["mem_ratio"]

        total_cpu_pct += cpu_pct
        max_mem_ratio = max(max_mem_ratio, mem_ratio)
        total_disk_mb_s += disk_mb_s
        total_disk_iops += disk_iops
        total_net_mb_s += net_mb_s
        total_net_drops += max(0, s2["net_drops"] - s1["net_drops"])

        dep = _deployment_name_for_pod(pod)
        entry = by_deployment.setdefault(
            dep,
            {
                "deployment": dep,
                "colocated_count": 0,
                "cpu_percent": 0.0,
                "memory_ratio": 0.0,
                "disk_mb_s": 0.0,
                "net_mb_s": 0.0,
            },
        )
        entry["colocated_count"] += 1
        entry["cpu_percent"] += cpu_pct
        entry["memory_ratio"] = max(entry["memory_ratio"], mem_ratio)
        entry["disk_mb_s"] += disk_mb_s
        entry["net_mb_s"] += net_mb_s

    return {
        "latency_ms": latency_ms,
        "colocated": len(colocated) > 0,
        "victim_node": victim_node,
        "colocated_aggressors": len(colocated),
        "foreground_pods_monitored": len(fg_pods),
        "cpu": {
            "aggressor_cpu_percent": total_cpu_pct,
            "pressure_avg10": max_cpu_psi,
        },
        "memory": {
            "aggressor_memory_ratio": max_mem_ratio,
            "pressure_avg10": max_mem_psi,
            "victim_major_faults_delta": fg_majfault_delta,
        },
        "disk": {
            "aggressor_disk_mb_s": total_disk_mb_s,
            "aggressor_iops": total_disk_iops,
            "pressure_avg10": max_io_psi,
        },
        "network": {
            "aggressor_net_mb_s": total_net_mb_s,
            "packet_drops_delta": total_net_drops,
        },
        "victim": {
            "cpu_percent": fg_cpu_pct,
            "memory_ratio": fg_mem_ratio,
            "disk_mb_s": fg_disk_mb_s,
            "net_mb_s": fg_net_mb_s,
        },
        "aggressor_profiles": list(by_deployment.values()),
    }


def main():
    detector = CPUInterferenceDetector()

    print("IARM LIVE CPU INTERFERENCE MONITOR")
    print(f"Victim endpoint: {VICTIM_URL}")
    print(f"CSV output: {CSV_PATH}")
    print("Press Ctrl+C to stop.\n")

    fields = [
        "timestamp",
        "victim_latency_ms",
        "victim_cpu_pressure_avg10",
        "aggressor_cpu_percent",
        "matched_aggressors",
        "total_aggressors",
        "sample_coverage",
        "victim_node",
        "colocated_aggressors",
        "interference_detected",
        "status",
        "positive_streak",
    ]

    new_file = not CSV_PATH.exists() or CSV_PATH.stat().st_size == 0

    with CSV_PATH.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)

        if new_file:
            writer.writeheader()

        window = 0

        while True:
            window += 1
            print(f"\n===== WINDOW {window} =====")

            victim_pods = get_pods(VICTIM_SELECTOR)
            if len(victim_pods) != 1:
                raise RuntimeError(
                    f"Expected one running victim, found {len(victim_pods)}"
                )

            victim = victim_pods[0]
            aggressors = get_pods(AGGRESSOR_SELECTOR)

            victim_node, colocated = get_colocation(victim, aggressors)

            latency = measure_latency()
            pressure = read_pressure(victim)
            cpu_percent, matched, total, coverage = sample_aggressor_cpu()

            observation = {
                "latency_ms": latency,
                "cpu_pressure_some_avg10": pressure,
                "aggressor_cpu_percent": cpu_percent,
                "colocated": len(colocated) > 0,
            }

            result = detector.evaluate(observation)

            print(f"Victim latency (median): {latency:.2f} ms")
            print(f"Victim CPU pressure:     {pressure:.2f}%")
            print(f"Aggressor CPU:           {cpu_percent:.2f}% of one core")
            print(f"Aggressor sample:        {matched}/{total} ({coverage:.0%})")
            print(f"Victim node:             {victim_node}")
            print(f"Co-located aggressors:   {len(colocated)}")
            print(f"Detector checks:         {result['checks']}")
            print(f"Positive streak:         {result['consecutive_positive_windows']}")
            print(f"Detection:               {result['status']}")

            writer.writerow({
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                "victim_latency_ms": round(latency, 2),
                "victim_cpu_pressure_avg10": round(pressure, 2),
                "aggressor_cpu_percent": round(cpu_percent, 2),
                "matched_aggressors": matched,
                "total_aggressors": total,
                "sample_coverage": round(coverage, 3),
                "victim_node": victim_node,
                "colocated_aggressors": len(colocated),
                "interference_detected": result["interference_detected"],
                "status": result["status"],
                "positive_streak": result["consecutive_positive_windows"],
            })
            file.flush()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
    except Exception as exc:
        print(f"\nMONITOR ERROR: {exc}")
        raise
