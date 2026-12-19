from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter
import os
import platform
import sqlite3
import time
import uuid

from fastapi import FastAPI, Query
from pydantic import BaseModel

try:
    import psycopg2
except ImportError:
    psycopg2 = None

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./payments.db")
AUDIT_LOG_PATH = os.getenv("PAYMENT_AUDIT_LOG", "/tmp/payment_audit.log")
IS_POSTGRES = DATABASE_URL.startswith("postgres")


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
            try:
                cur.execute("ALTER TABLE payments ADD COLUMN payment_method TEXT NOT NULL DEFAULT 'UPI'")
                conn.commit()
            except Exception:
                conn.rollback()
            conn.commit()
            cur.close()
            conn.close()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(delay)
    raise RuntimeError(f"payments-db init failed: {last_err}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(title="ShopPulse Payment Service", version="1.0.0", lifespan=lifespan)


class ChargeRequest(BaseModel):
    order_id: str
    customer_name: str
    amount: float
    payment_method: str = "UPI"


@app.get("/health")
def health():
    return {"service": "payment-service", "db": "postgres" if IS_POSTGRES else "sqlite", "status": "healthy"}


@app.post("/payments/charge")
def charge_payment(req: ChargeRequest):
    start = perf_counter()
    payment_id = f"PAY-{uuid.uuid4().hex[:10].upper()}"
    now = time.time()

    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"INSERT INTO payments (id, order_id, customer_name, amount, payment_method, status, created_at) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
            (payment_id, req.order_id, req.customer_name, round(req.amount, 2), req.payment_method, "APPROVED", now),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    # Synchronous payment audit receipt (block I/O sensitive)
    with open(AUDIT_LOG_PATH, "a", encoding="utf-8") as f:
        f.write(f"{now:.3f},{payment_id},{req.order_id},{req.payment_method},{req.amount:.2f},APPROVED\n")
        f.flush()
        os.fsync(f.fileno())

    return {
        "service": "payment-service",
        "payment_id": payment_id,
        "order_id": req.order_id,
        "amount": round(req.amount, 2),
        "payment_method": req.payment_method,
        "status": "APPROVED",
        "processing_time_seconds": perf_counter() - start,
        "hostname": platform.node(),
    }


@app.get("/payments")
def list_payments(limit: int = Query(default=20, le=200)):
    start = perf_counter()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"SELECT id, order_id, customer_name, amount, payment_method, status, created_at FROM payments ORDER BY created_at DESC LIMIT {ph}",
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
    finally:
        conn.close()

    return {
        "service": "payment-service",
        "count": len(rows),
        "payments": rows,
        "processing_time_seconds": perf_counter() - start,
    }
