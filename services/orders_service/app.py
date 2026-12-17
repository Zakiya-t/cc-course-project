from contextlib import asynccontextmanager
from time import perf_counter
import json
import os
import platform
import sqlite3
import time
import urllib.error
import urllib.request
import uuid

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

try:
    import psycopg2
except ImportError:
    psycopg2 = None

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./orders.db")
PRODUCTS_URL = os.getenv("PRODUCTS_URL", "http://products-service:8001").rstrip("/")
PAYMENT_URL = os.getenv("PAYMENT_URL", "http://payment-service:8003").rstrip("/")
LEDGER_URL = os.getenv("LEDGER_URL", "").rstrip("/")
IS_POSTGRES = DATABASE_URL.startswith("postgres")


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
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    product_id INTEGER NOT NULL,
                    product_name TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    total_amount REAL NOT NULL,
                    payment_id TEXT NOT NULL,
                    customer_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
            conn.commit()
            cur.close()
            conn.close()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(delay)
    raise RuntimeError(f"orders-db init failed: {last_err}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(title="ShopPulse Orders Service", version="1.0.0", lifespan=lifespan)


class OrderRequest(BaseModel):
    product_id: int = 1
    quantity: int = 1
    customer_name: str = "online-shopper"


def _post_json(url: str, payload: dict):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise HTTPException(status_code=exc.code, detail=exc.read().decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Downstream call failed ({url}): {exc}")


@app.get("/health")
def health():
    return {"service": "orders-service", "db": "postgres" if IS_POSTGRES else "sqlite", "status": "healthy"}


@app.post("/orders")
def create_order(req: OrderRequest):
    start = perf_counter()
    order_id = f"ORD-{uuid.uuid4().hex[:10].upper()}"
    qty = max(1, req.quantity)

    # 1. Reserve product stock in products-service (uses products-db)
    t_prod = perf_counter()
    prod = _post_json(
        f"{PRODUCTS_URL}/products/reserve",
        {"product_id": req.product_id, "quantity": qty},
    )
    products_ms = (perf_counter() - t_prod) * 1000.0

    total_amount = round(float(prod["unit_price"]) * qty, 2)

    # 2. Charge payment in payment-service (uses payments-db)
    t_pay = perf_counter()
    pay = _post_json(
        f"{PAYMENT_URL}/payments/charge",
        {"order_id": order_id, "customer_name": req.customer_name, "amount": total_amount},
    )
    payment_ms = (perf_counter() - t_pay) * 1000.0

    # 3. Persist order in orders-db
    t_db = perf_counter()
    now = time.time()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"INSERT INTO orders (id, product_id, product_name, quantity, total_amount, payment_id, customer_name, status, created_at) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
            (order_id, req.product_id, prod["name"], qty, total_amount, pay["payment_id"], req.customer_name, "CONFIRMED", now),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    db_ms = (perf_counter() - t_db) * 1000.0

    # 4. Best-effort async-like audit record in ledger-analytics-service (never blocks checkout if throttled)
    if LEDGER_URL:
        try:
            _req = urllib.request.Request(
                f"{LEDGER_URL}/ledger/record",
                data=json.dumps({
                    "order_id": order_id,
                    "customer_name": req.customer_name,
                    "amount": total_amount,
                    "category": "Order",
                }).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(_req, timeout=0.6) as _resp:
                _resp.read()
        except Exception:
            pass

    return {
        "service": "orders-service",
        "order_id": order_id,
        "product_name": prod["name"],
        "quantity": qty,
        "total_amount": total_amount,
        "payment_id": pay["payment_id"],
        "status": "CONFIRMED",
        "latency_breakdown_ms": {
            "products_service": round(products_ms, 2),
            "payment_service": round(payment_ms, 2),
            "orders_db": round(db_ms, 2),
        },
        "processing_time_seconds": perf_counter() - start,
        "hostname": platform.node(),
    }


@app.get("/orders")
def list_orders(limit: int = Query(default=20, le=200)):
    start = perf_counter()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"SELECT id, product_id, product_name, quantity, total_amount, payment_id, customer_name, status, created_at FROM orders ORDER BY created_at DESC LIMIT {ph}",
            (limit,),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
    finally:
        conn.close()

    return {
        "service": "orders-service",
        "count": len(rows),
        "orders": rows,
        "processing_time_seconds": perf_counter() - start,
    }
