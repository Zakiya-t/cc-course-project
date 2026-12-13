from fastapi import FastAPI, Response
from time import perf_counter
import os
import platform
import tempfile

app = FastAPI(
    title="IARM Victim Application",
    description="A multi-resource benchmark application for interference-aware resource management.",
    version="2.0.0",
)


@app.get("/")
def home():
    return {
        "application": "IARM Victim",
        "status": "running",
        "endpoints": ["/work", "/work/memory", "/work/disk", "/work/network", "/work/all"],
    }


@app.get("/health")
def health():
    return {"status": "healthy"}


@app.get("/work")
def work(iterations: int = 1000000):
    """CPU-sensitive workload (backward-compatible default endpoint)."""
    start = perf_counter()

    result = 0
    for i in range(iterations):
        result += i * i

    elapsed = perf_counter() - start

    return {
        "application": "IARM Victim",
        "resource": "cpu",
        "iterations": iterations,
        "result": result,
        "processing_time_seconds": elapsed,
        "hostname": platform.node(),
        "process_id": os.getpid(),
    }


@app.get("/work/memory")
def work_memory(size_mb: int = 32, passes: int = 3):
    """Memory-sensitive workload stressing page allocation and page-stride access."""
    start = perf_counter()

    size_bytes = max(1, size_mb) * 1024 * 1024
    buf = bytearray(size_bytes)
    checksum = 0
    page_stride = 4096

    for p in range(max(1, passes)):
        val = (p + 1) & 0xFF
        for offset in range(0, size_bytes, page_stride):
            buf[offset] = val
            checksum += buf[offset]

    elapsed = perf_counter() - start

    return {
        "application": "IARM Victim",
        "resource": "memory",
        "size_mb": size_mb,
        "passes": passes,
        "checksum": checksum,
        "processing_time_seconds": elapsed,
        "hostname": platform.node(),
        "process_id": os.getpid(),
    }


@app.get("/work/disk")
def work_disk(kb: int = 512, sync: bool = True):
    """Disk I/O-sensitive workload performing synchronous write, fsync, and read."""
    start = perf_counter()

    payload = b"IARM_IO_" * max(1, (kb * 1024) // 8)
    fd, temp_path = tempfile.mkstemp(prefix="iarm_victim_", suffix=".dat")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(payload)
            f.flush()
            if sync:
                os.fsync(f.fileno())

        with open(temp_path, "rb") as f:
            read_back = f.read()
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)

    elapsed = perf_counter() - start

    return {
        "application": "IARM Victim",
        "resource": "disk",
        "bytes_written": len(payload),
        "bytes_read": len(read_back),
        "sync": sync,
        "processing_time_seconds": elapsed,
        "hostname": platform.node(),
        "process_id": os.getpid(),
    }


@app.get("/work/network")
def work_network(size_kb: int = 256):
    """Network-sensitive endpoint returning a fixed-size response payload."""
    start = perf_counter()
    payload = ("N" * max(1, size_kb * 1024)).encode("ascii")
    elapsed = perf_counter() - start
    return Response(
        content=payload,
        media_type="application/octet-stream",
        headers={"X-Processing-Time-Seconds": f"{elapsed:.6f}"},
    )


@app.get("/work/all")
def work_all(iterations: int = 300000, size_mb: int = 16, disk_kb: int = 256):
    """Composite endpoint sensitive to CPU, memory, and synchronous disk I/O."""
    total_start = perf_counter()
    cpu_res = work(iterations=iterations)
    mem_res = work_memory(size_mb=size_mb, passes=2)
    disk_res = work_disk(kb=disk_kb, sync=True)
    total_elapsed = perf_counter() - total_start

    return {
        "application": "IARM Victim",
        "resource": "multi",
        "processing_time_seconds": total_elapsed,
        "breakdown_ms": {
            "cpu": round(cpu_res["processing_time_seconds"] * 1000, 2),
            "memory": round(mem_res["processing_time_seconds"] * 1000, 2),
            "disk": round(disk_res["processing_time_seconds"] * 1000, 2),
        },
        "hostname": platform.node(),
    }
