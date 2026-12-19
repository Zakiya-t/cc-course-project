from contextlib import asynccontextmanager
from pathlib import Path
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
_records_target = 0
_job_started_at = 0.0
_records_counter = None
_stop_event = None
_workers = []


def _connect():
    if IS_POSTGRES:
        return psycopg2.connect(DATABASE_URL)
    path = DATABASE_URL.replace("sqlite:///", "", 1)
    return sqlite3.connect(path, check_same_thread=False)


def _apply_schema(cur):
    sql = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if stmt:
            cur.execute(stmt)


def init_db(retries=20, delay=2.0):
    last_err = None
    for _ in range(retries):
        try:
            conn = _connect()
            cur = conn.cursor()
            _apply_schema(cur)
            conn.commit()
            cur.execute("SELECT COUNT(*) FROM ledger_entries")
            count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM ledger_entries WHERE order_id LIKE 'ORD-SEED-%' AND amount < 200")
            legacy_seed = cur.fetchone()[0]
            ph = "%s" if IS_POSTGRES else "?"
            cats = ["Electronics", "Fashion", "Home", "Books", "Fitness"]
            names = ["Aarav Sharma", "Priya Nair", "Rohan Verma", "Ananya Iyer", "Vikram Patel", "Sneha Rao"]
            if count == 0:
                rows = [
                    (
                        f"LDG-{1000 + i}",
                        f"ORD-SEED-{i}",
                        names[i % len(names)],
                        round(299.0 + (i % 40) * 125.0, 2),
                        cats[i % len(cats)],
                        time.time() - i * 60,
                    )
                    for i in range(1, 201)
                ]
                cur.executemany(
                    f"INSERT INTO ledger_entries (id, order_id, customer_name, amount, category, created_at) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                    rows,
                )
            elif legacy_seed > 0:
                rows = [
                    (
                        names[i % len(names)],
                        round(299.0 + (i % 40) * 125.0, 2),
                        cats[i % len(cats)],
                        f"LDG-{1000 + i}",
                    )
                    for i in range(1, 201)
                ]
                cur.executemany(
                    f"UPDATE ledger_entries SET customer_name={ph}, amount={ph}, category={ph} WHERE id={ph}",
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


# --- Heavy Business Job Workers (run as separate OS processes querying ledger-db) ---

def _fetch_ledger_rows():
    """Fetch real ledger transaction rows from ledger-db as input to batch analytics."""
    try:
        conn = _connect()
        cur = conn.cursor()
        cur.execute("SELECT id, order_id, customer_name, amount, category FROM ledger_entries LIMIT 500")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        if rows:
            return rows
    except Exception:
        pass
    return [("LDG-1", "ORD-1", "customer", 1499.0, "Electronics")]


def _inc_counter(counter, delta):
    if counter is not None:
        with counter.get_lock():
            counter.value += delta


def _cpu_analytics_worker(stop_evt, db_url, records, counter):
    """Heavy Sales & Dynamic Pricing Analytics over ledger-db records."""
    rows = _fetch_ledger_rows()
    batch = max(500, min(int(records), 100000))
    step = max(250, batch // 10)
    while not stop_evt.is_set():
        acc = 0.0
        n = len(rows)
        for idx in range(batch):
            row = rows[idx % n]
            amt = float(row[3])
            acc += math.sqrt(amt + (idx % 97) + 1.0) * math.sin((idx % 360) * 0.01745) + (amt * 0.18)
            if (idx + 1) % step == 0:
                _inc_counter(counter, step)
                if stop_evt.is_set():
                    break


def _memory_aggregation_worker(stop_evt, records, counter):
    """Heavy In-Memory Purchase History Aggregation sized from target record count."""
    mb = max(160, min(280, int(140 + (records / 100000.0) * 140)))
    buf = bytearray(mb * 1024 * 1024)
    rows = _fetch_ledger_rows()
    step = 0
    while not stop_evt.is_set():
        step = (step + 1) & 0xFF
        for off in range(0, len(buf), 4096):
            buf[off] = (step + int(rows[off % len(rows)][3])) & 0xFF
        _inc_counter(counter, min(records, 2500))
        stop_evt.wait(0.05)


def _disk_export_worker(stop_evt, worker_id, records, counter):
    """Heavy Bulk Ledger Receipt & Audit Archive Export (sync block I/O)."""
    path = f"/tmp/ledger_export_{worker_id}.csv"
    rows = _fetch_ledger_rows()
    sample = "\n".join(f"{r[0]},{r[1]},{r[2]},{r[3]},{r[4]},SETTLED" for r in rows[:50]) + "\n"
    chunk = (sample * max(40, min(140, int(40 + (records / 100000.0) * 100)))).encode("utf-8")
    try:
        while not stop_evt.is_set():
            with open(path, "wb") as f:
                for _ in range(32):
                    f.write(chunk)
                f.flush()
                os.fsync(f.fileno())
            with open(path, "rb") as f:
                _ = f.read(1024 * 1024)
            _inc_counter(counter, max(250, min(5000, records // 10)))
            stop_evt.wait(0.01)
    finally:
        if os.path.exists(path):
            os.remove(path)


def _network_sync_worker(stop_evt, host, port, records, counter):
    """Heavy Bulk Ledger / Catalog Replication Stream."""
    size_kb = max(256, min(1024, int(256 + (records / 100000.0) * 768)))
    req = (
        f"GET /work/network?size_kb={size_kb} HTTP/1.1\r\n"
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
        _inc_counter(counter, max(200, min(4000, records // 15)))
        stop_evt.wait(0.005)


def stop_heavy_jobs():
    global _active_mode, _records_target, _job_started_at, _records_counter, _stop_event, _workers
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
        _records_target = 0
        _job_started_at = 0.0
        _records_counter = None
        return {"status": "stopped", "active_mode": _active_mode}


def start_heavy_job(mode: str, workers: int = 8, records: int = 25000):
    global _active_mode, _records_target, _job_started_at, _records_counter, _stop_event, _workers
    mode = mode.lower()
    valid = {"cpu", "memory", "disk", "network", "multi"}
    if mode not in valid:
        raise HTTPException(status_code=400, detail=f"Invalid job mode '{mode}'. Valid: {sorted(valid)}")

    stop_heavy_jobs()
    ctx = multiprocessing.get_context("spawn") if os.name == "nt" else multiprocessing.get_context("fork")

    rec_count = max(1000, min(int(records), 100000))
    # Scale process count meaningfully with both workers selector and large record counts
    effective_workers = max(1, min(int(workers), 24))
    if mode == "cpu" and rec_count >= 50000 and effective_workers < 16:
        effective_workers = max(effective_workers, 16)

    with _job_lock:
        _stop_event = ctx.Event()
        _records_counter = ctx.Value("i", 0)
        _active_mode = mode
        _records_target = rec_count
        _job_started_at = time.time()
        spawned = []

        if mode == "cpu":
            for _ in range(effective_workers):
                spawned.append(
                    ctx.Process(
                        target=_cpu_analytics_worker,
                        args=(_stop_event, DATABASE_URL, rec_count, _records_counter),
                        daemon=True,
                    )
                )
        elif mode == "memory":
            for _ in range(min(effective_workers, 3)):
                spawned.append(
                    ctx.Process(
                        target=_memory_aggregation_worker,
                        args=(_stop_event, rec_count, _records_counter),
                        daemon=True,
                    )
                )
        elif mode == "disk":
            for i in range(min(effective_workers, 6)):
                spawned.append(
                    ctx.Process(
                        target=_disk_export_worker,
                        args=(_stop_event, i, rec_count, _records_counter),
                        daemon=True,
                    )
                )
        elif mode == "network":
            for _ in range(min(effective_workers, 10)):
                spawned.append(
                    ctx.Process(
                        target=_network_sync_worker,
                        args=(_stop_event, GATEWAY_HOST, GATEWAY_PORT, rec_count, _records_counter),
                        daemon=True,
                    )
                )
        elif mode == "multi":
            for _ in range(max(2, effective_workers // 2)):
                spawned.append(
                    ctx.Process(
                        target=_cpu_analytics_worker,
                        args=(_stop_event, DATABASE_URL, rec_count, _records_counter),
                        daemon=True,
                    )
                )
            for i in range(min(4, max(2, effective_workers // 2))):
                spawned.append(
                    ctx.Process(
                        target=_disk_export_worker,
                        args=(_stop_event, i, rec_count, _records_counter),
                        daemon=True,
                    )
                )

        for p in spawned:
            p.start()
        _workers = spawned
        return {
            "status": "started",
            "active_mode": _active_mode,
            "worker_processes": len(_workers),
            "records_target": _records_target,
        }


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

        cur.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0), COALESCE(AVG(amount), 0) FROM ledger_entries")
        tot_count, tot_rev, avg_amt = cur.fetchone()

        cur.execute(
            "SELECT category, COUNT(*), COALESCE(SUM(amount), 0) FROM ledger_entries GROUP BY category ORDER BY SUM(amount) DESC"
        )
        cat_rows = [
            {"category": c, "count": int(cnt), "revenue": round(float(rev), 2)}
            for c, cnt, rev in cur.fetchall()
        ]
        cur.close()
    finally:
        conn.close()

    with _job_lock:
        alive = sum(1 for p in _workers if p.is_alive())
        processed = _records_counter.value if _records_counter is not None else 0
        elapsed = round(time.time() - _job_started_at, 1) if _job_started_at else 0.0
        job_info = {
            "active_mode": _active_mode,
            "alive_workers": alive,
            "records_target": _records_target,
            "records_processed": processed,
            "elapsed_seconds": elapsed,
        }

    return {
        "service": "ledger-analytics-service",
        "count": len(rows),
        "total_count": int(tot_count),
        "total_revenue": round(float(tot_rev), 2),
        "avg_amount": round(float(avg_amt), 2),
        "category_breakdown": cat_rows,
        "entries": rows,
        "active_job_mode": _active_mode,
        "job_status": job_info,
        "processing_time_seconds": perf_counter() - start,
        "hostname": platform.node(),
    }


@app.post("/jobs/start")
def api_start_job(mode: str = "cpu", workers: int = 8, records: int = 25000):
    return start_heavy_job(mode=mode, workers=workers, records=records)


@app.post("/jobs/stop")
def api_stop_job():
    return stop_heavy_jobs()


@app.get("/jobs/status")
def api_job_status():
    with _job_lock:
        alive = sum(1 for p in _workers if p.is_alive())
        processed = _records_counter.value if _records_counter is not None else 0
        elapsed = round(time.time() - _job_started_at, 1) if _job_started_at else 0.0
        return {
            "active_mode": _active_mode,
            "alive_workers": alive,
            "records_target": _records_target,
            "records_processed": processed,
            "elapsed_seconds": elapsed,
        }
