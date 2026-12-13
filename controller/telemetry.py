
import csv
import json
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

# ---------------- CONFIGURATION ----------------

NAMESPACE = "iarm-workloads"
INTERVAL_SECONDS = 2

CONTAINERS = {
    "victim": "deployment/iarm-victim",
    "cpu_aggressor": "deployment/iarm-cpu-aggressor",
}

OUTPUT_FILE = Path("results/telemetry.csv")

REMOTE_COMMAND = """
echo __CPU__
cat /sys/fs/cgroup/cpu.stat
echo __MEMORY__
cat /sys/fs/cgroup/memory.current
cat /sys/fs/cgroup/memory.max
echo __IO__
cat /sys/fs/cgroup/io.stat
echo __NETWORK__
cat /proc/net/dev
"""


# ---------------- CONTAINER METRICS ----------------

def read_container_metrics(target):
    """Read cumulative resource counters from a container."""

    result = subprocess.run(
        [
            "kubectl", "exec", target,
            "-n", NAMESPACE,
            "--", "sh", "-c", REMOTE_COMMAND
        ],
        capture_output=True,
        text=True,
        timeout=15
    )

    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())

    sections = {}
    current_section = None

    for line in result.stdout.splitlines():
        line = line.strip()

        if line.startswith("__") and line.endswith("__"):
            current_section = line.strip("_")
            sections[current_section] = []
        elif current_section:
            sections[current_section].append(line)

    # CPU statistics
    cpu = {}

    for line in sections.get("CPU", []):
        parts = line.split()

        if len(parts) == 2:
            cpu[parts[0]] = int(parts[1])

    # Memory statistics
    memory_lines = sections.get("MEMORY", [])

    if len(memory_lines) < 2:
        raise ValueError("Incomplete memory statistics")

    memory_current = int(memory_lines[0])

    memory_max = (
        None if memory_lines[1] == "max"
        else int(memory_lines[1])
    )

    # Disk I/O statistics
    io_read = 0
    io_write = 0

    for line in sections.get("IO", []):
        for item in line.split()[1:]:

            if item.startswith("rbytes="):
                io_read += int(item.split("=")[1])

            elif item.startswith("wbytes="):
                io_write += int(item.split("=")[1])

    # Network statistics
    network_rx = 0
    network_tx = 0

    network_lines = sections.get("NETWORK", [])

    for line in network_lines:
        if ":" not in line:
            continue

        interface, values = line.split(":", 1)
        interface = interface.strip()

        if interface == "lo":
            continue

        counters = values.split()

        if len(counters) >= 9:
            network_rx += int(counters[0])
            network_tx += int(counters[8])

    return {
        "cpu_usage_usec": cpu.get("usage_usec", 0),
        "cpu_throttled_usec": cpu.get("throttled_usec", 0),
        "nr_throttled": cpu.get("nr_throttled", 0),
        "memory_current_bytes": memory_current,
        "memory_max_bytes": memory_max,
        "disk_read_bytes": io_read,
        "disk_write_bytes": io_write,
        "network_rx_bytes": network_rx,
        "network_tx_bytes": network_tx,
    }


# ---------------- APPLICATION LATENCY ----------------

def measure_victim_latency():
    """Measure victim client and server response time."""

    url = "http://localhost:8000/work?iterations=1000000"

    start = time.perf_counter()

    with urllib.request.urlopen(url, timeout=10) as response:
        data = json.loads(response.read().decode())

    client_ms = (time.perf_counter() - start) * 1000

    server_ms = data["processing_time_seconds"] * 1000

    return client_ms, server_ms


# ---------------- RATE CALCULATION ----------------

def calculate_rate(current, previous, elapsed):
    """Calculate throughput in MiB per second."""

    if elapsed <= 0:
        return None

    difference = current - previous

    if difference < 0:
        return None

    return difference / elapsed / (1024 * 1024)


def calculate_interval_metrics(current, previous, elapsed):
    """Calculate CPU percentage and I/O/network rates."""

    if previous is None or elapsed <= 0:
        return {
            "cpu_usage_percent_one_core": None,
            "disk_read_mb_s": None,
            "disk_write_mb_s": None,
            "network_rx_mb_s": None,
            "network_tx_mb_s": None,
        }

    cpu_delta = (
        current["cpu_usage_usec"]
        - previous["cpu_usage_usec"]
    )

    cpu_percent = (
        (cpu_delta / (elapsed * 1_000_000)) * 100
        if cpu_delta >= 0 else None
    )

    return {
        "cpu_usage_percent_one_core": cpu_percent,

        "disk_read_mb_s": calculate_rate(
            current["disk_read_bytes"],
            previous["disk_read_bytes"],
            elapsed
        ),

        "disk_write_mb_s": calculate_rate(
            current["disk_write_bytes"],
            previous["disk_write_bytes"],
            elapsed
        ),

        "network_rx_mb_s": calculate_rate(
            current["network_rx_bytes"],
            previous["network_rx_bytes"],
            elapsed
        ),

        "network_tx_mb_s": calculate_rate(
            current["network_tx_bytes"],
            previous["network_tx_bytes"],
            elapsed
        ),
    }


# ---------------- MAIN COLLECTOR ----------------

def main():

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    fields = [
        "timestamp_utc",
        "container",

        "cpu_usage_usec",
        "cpu_usage_percent_one_core",
        "cpu_throttled_usec",
        "nr_throttled",

        "memory_current_bytes",
        "memory_max_bytes",

        "disk_read_bytes",
        "disk_write_bytes",
        "disk_read_mb_s",
        "disk_write_mb_s",

        "network_rx_bytes",
        "network_tx_bytes",
        "network_rx_mb_s",
        "network_tx_mb_s",

        "victim_client_latency_ms",
        "victim_server_processing_ms",
    ]

    previous = {}

    print("IARM Telemetry Collector started.")
    print("Press Ctrl+C to stop.")
    print(f"Output: {OUTPUT_FILE}")

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()

        try:

            while True:

                cycle_start = time.perf_counter()

                timestamp = datetime.now(
                    timezone.utc
                ).isoformat()

                # Measure victim latency once per cycle
                try:
                    latency_client, latency_server = (
                        measure_victim_latency()
                    )

                except Exception as error:
                    print(f"Victim latency error: {error}")

                    latency_client = None
                    latency_server = None

                for name, target in CONTAINERS.items():

                    try:

                        metrics = read_container_metrics(target)

                        now = time.perf_counter()

                        old = previous.get(name)

                        elapsed = (
                            now - old["time"]
                            if old is not None
                            else None
                        )

                        interval_metrics = calculate_interval_metrics(
                            metrics,
                            old["metrics"] if old else None,
                            elapsed if elapsed is not None else 0
                        )

                        # Save current measurements for next interval
                        previous[name] = {
                            "metrics": metrics,
                            "time": now,
                        }

                        row = {
                            "timestamp_utc": timestamp,
                            "container": name,

                            **metrics,
                            **interval_metrics,

                            "victim_client_latency_ms": (
                                latency_client
                                if name == "victim" else None
                            ),

                            "victim_server_processing_ms": (
                                latency_server
                                if name == "victim" else None
                            ),
                        }

                        writer.writerow(row)
                        file.flush()

                        cpu = interval_metrics[
                            "cpu_usage_percent_one_core"
                        ]

                        cpu_display = (
                            "warming up"
                            if cpu is None
                            else f"{cpu:.2f}%"
                        )

                        print(
                            f"{name:15} | "
                            f"CPU: {cpu_display:12} | "
                            f"RAM: "
                            f"{metrics['memory_current_bytes'] / 1024**2:.2f} MiB"
                        )

                    except Exception as error:
                        print(f"{name}: collection failed: {error}")

                remaining = INTERVAL_SECONDS - (
                    time.perf_counter() - cycle_start
                )

                time.sleep(max(0, remaining))

        except KeyboardInterrupt:
            print("\nIARM Telemetry Collector stopped.")


if __name__ == "__main__":
    main()

