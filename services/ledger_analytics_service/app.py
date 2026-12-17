from contextlib import asynccontextmanager
from time import perf_counter
import math
import multiprocessing
import os
import platform
import socket
import sqlite3
import threading
import time
import uuid

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

try:
    import psycopg2
except ImportError:
    psycopg2 = None

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./ledger.db")
GATEWAY_HOST = os.getenv("GATEWAY_HOST", "api-gateway.iarm-workloads.svc.cluster.local")
GATEWAY_PORT = int(os.getenv("GATEWAY_PORT", "8000"))
IS_POSTGRES = DATABASE_URL.startswith("postgres")

_job_lock = threading.Lock()
_active_mode = "idle"
_stop_event = None
_workers = []


def _connect():
    if IS_POSTGRES:
        return psycopg2.connect(DATABASE_URL)
    path = DATABASE_URL.replace("sqlite:///", "", 1)
    return sqlite3.connect(path, check_same_thread=False)


def init_db(retries=20, delay=2.0):
    last_err = None
    for _ in range(retries):
        try:
            conn = _connect()
            cur = conn.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS ledger_entries (
                    id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    customer_name TEXT NOT NULL,
                    amount REAL NOT NULL,
                    category TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            cur.execute("SELECT COUNT(*) FROM ledger_entries")
            if cur.fetchone()[0] == 0:
                ph = "%s" if IS_POSTGRES else "?"
                rows = [
                    (
                        f"LDG-{1000 + i}",
                        f"ORD-SEED-{i}",
                        f"customer-{i % 50}",
                        round(19.99 + (i % 40) * 3.5, 2),
                        ["Electronics", "Fashion", "Home", "Books"][i % 4],
                        time.time() - i * 60,
                    )
                    for i in range(1, 201)
                ]
                cur.executemany(
                    f"INSERT INTO ledger_entries (id, order_id, customer_name, amount, category, created_at) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                    rows,
                )
            conn.commit()
            cur.close()
            conn.close()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(delay)
    raise RuntimeError(f"ledger-db init failed: {last_err}")


# --- Heavy Business Job Workers (run as separate OS processes to bypass GIL) ---

def _cpu_analytics_worker(stop_evt):
    """Heavy Sales & Dynamic Pricing Analytics aggregation."""
    while not stop_evt.is_set():
        acc = 0.0
        for sku in range(1, 120000):
            acc += math.sqrt(sku) * math.sin(sku * 0.01) + (sku % 19) * 0.35


def _memory_aggregation_worker(stop_evt):
    """Heavy In-Memory Purchase History Aggregation."""
    buf = bytearray(220 * 1024 * 1024)
    step = 0
    while not stop_evt.is_set():
        step = (step + 1) & 0xFF
        for off in range(0, len(buf), 4096):
            buf[off] = step
        stop_evt.wait(0.05)


def _disk_export_worker(stop_evt, worker_id):
    """Heavy Bulk Ledger Receipt & Audit Archive Export (sync block I/O)."""
    path = f"/tmp/ledger_export_{worker_id}.bin"
    chunk = b"SHOPPULSE_LEDGER_ARCHIVE_ENTRY_" * 4096
    try:
        while not stop_evt.is_set():
            with open(path, "wb") as f:
                for _ in range(128):
                    f.write(chunk)
                f.flush()
                os.fsync(f.fileno())
            with open(path, "rb") as f:
                _ = f.read(1024 * 1024)
            stop_evt.wait(0.01)
    finally:
        if os.path.exists(path):
            os.remove(path)


def _network_sync_worker(stop_evt, host, port):
    """Heavy Bulk Ledger / Catalog Replication Stream."""
    req = (
        f"GET /work/network?size_kb=512 HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii")
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_chunk = b"SYNC" * 8192
    while not stop_evt.is_set():
        try:
            with socket.create_connection((host, port), timeout=2) as s:
                s.sendall(req)
                while s.recv(65536):
                    pass
        except OSError:
            pass
        try:
            udp_sock.sendto(udp_chunk, (host, 9999))
        except OSError:
            pass
        stop_evt.wait(0.005)


def stop_heavy_jobs():
    global _active_mode, _stop_event, _workers
    with _job_lock:
        if _stop_event is not None:
            _stop_event.set()
        for p in _workers:
            if p.is_alive():
                p.join(timeout=1.5)
            if p.is_alive():
                p.terminate()
        _workers = []
        _stop_event = None
        _active_mode = "idle"
        return {"status": "stopped", "active_mode": _active_mode}


def start_heavy_job(mode: str, workers: int = 8):
    global _active_mode, _stop_event, _workers
    mode = mode.lower()
    valid = {"cpu", "memory", "disk", "network", "multi"}
    if mode not in valid:
        raise HTTPException(status_code=400, detail=f"Invalid job mode '{mode}'. Valid: {sorted(valid)}")

    stop_heavy_jobs()
    ctx = multiprocessing.get_context("spawn") if os.name == "nt" else multiprocessing.get_context("fork")

    with _job_lock:
        _stop_event = ctx.Event()
        _active_mode = mode
        count = max(1, min(workers, 24))
        spawned = []

        if mode == "cpu":
            for _ in range(count):
                spawned.append(ctx.Process(target=_cpu_analytics_worker, args=(_stop_event,), daemon=True))
        elif mode == "memory":
            for _ in range(min(count, 3)):
                spawned.append(ctx.Process(target=_memory_aggregation_worker, args=(_stop_event,), daemon=True))
        elif mode == "disk":
            for i in range(min(count, 6)):
                spawned.append(ctx.Process(target=_disk_export_worker, args=(_stop_event, i), daemon=True))
        elif mode == "network":
            for _ in range(min(count, 10)):
                spawned.append(
                    ctx.Process(target=_network_sync_worker, args=(_stop_event, GATEWAY_HOST, GATEWAY_PORT), daemon=True)
                )
        elif mode == "multi":
            for _ in range(max(2, count // 2)):
                spawned.append(ctx.Process(target=_cpu_analytics_worker, args=(_stop_event,), daemon=True))
            for i in range(min(4, max(2, count // 2))):
                spawned.append(ctx.Process(target=_disk_export_worker, args=(_stop_event, i), daemon=True))

        for p in spawned:
            p.start()
        _workers = spawned
        return {"status": "started", "active_mode": _active_mode, "worker_processes": len(_workers)}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield
    stop_heavy_jobs()


app = FastAPI(title="ShopPulse Ledger & Analytics Service", version="1.0.0", lifespan=lifespan)


class LedgerEntryRequest(BaseModel):
    order_id: str
    customer_name: str
    amount: float
    category: str = "General"


@app.get("/health")
def health():
    return {
        "service": "ledger-analytics-service",
        "db": "postgres" if IS_POSTGRES else "sqlite",
        "active_job_mode": _active_mode,
        "status": "healthy",
    }


@app.post("/ledger/record")
def record_ledger(req: LedgerEntryRequest):
    start = perf_counter()
    entry_id = f"LDG-{uuid.uuid4().hex[:10].upper()}"
    now = time.time()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"INSERT INTO ledger_entries (id, order_id, customer_name, amount, category, created_at) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
            (entry_id, req.order_id, req.customer_name, round(req.amount, 2), req.category, now),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    return {
        "service": "ledger-analytics-service",
        "entry_id": entry_id,
        "processing_time_seconds": perf_counter() - start,
    }


@app.get("/ledger")
def list_ledger(limit: int = Query(default=20, le=200)):
    start = perf_counter()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"SELECT id, order_id, customer_name, amount, category, created_at FROM ledger_entries ORDER BY created_at DESC LIMIT {ph}",
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
    finally:
        conn.close()
    return {
        "service": "ledger-analytics-service",
        "count": len(rows),
        "entries": rows,
        "active_job_mode": _active_mode,
        "processing_time_seconds": perf_counter() - start,
        "hostname": platform.node(),
    }


@app.post("/jobs/start")
def api_start_job(mode: str = "cpu", workers: int = 8):
    return start_heavy_job(mode=mode, workers=workers)


@app.post("/jobs/stop")
def api_stop_job():
    return stop_heavy_jobs()


@app.get("/jobs/status")
def api_job_status():
    with _job_lock:
        alive = sum(1 for p in _workers if p.is_alive())
        return {"active_mode": _active_mode, "alive_workers": alive}
