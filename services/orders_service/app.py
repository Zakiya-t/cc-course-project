from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter
import json
import os
import platform
import sqlite3
import threading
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
            for col_sql in (
                "ALTER TABLE orders ADD COLUMN delivery_address TEXT NOT NULL DEFAULT 'Bengaluru 560001'",
                "ALTER TABLE orders ADD COLUMN payment_method TEXT NOT NULL DEFAULT 'UPI'",
            ):
                try:
                    cur.execute(col_sql)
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
    raise RuntimeError(f"orders-db init failed: {last_err}")


def _deliver_ledger_event(order_id: str, customer_name: str, amount: float, category: str = "Order"):
    if not LEDGER_URL:
        return True
    _req = urllib.request.Request(
        f"{LEDGER_URL}/ledger/record",
        data=json.dumps({
            "order_id": order_id,
            "customer_name": customer_name,
            "amount": amount,
            "category": category,
        }).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(_req, timeout=0.8) as _resp:
        _resp.read()
    return True


def flush_outbox_once(limit: int = 25):
    if not LEDGER_URL:
        return 0
    delivered = 0
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"SELECT id, order_id, customer_name, amount, category FROM order_outbox WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT {ph}",
            (limit,),
        )
        rows = cur.fetchall()
        for oid, ord_id, cname, amt, cat in rows:
            try:
                _deliver_ledger_event(ord_id, cname, float(amt), cat)
                cur.execute(f"UPDATE order_outbox SET status = 'DELIVERED' WHERE id = {ph}", (oid,))
                conn.commit()
                delivered += 1
            except Exception:
                break
        cur.close()
    finally:
        conn.close()
    return delivered


def _pending_outbox_count():
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM order_outbox WHERE status = 'PENDING'")
        cnt = int(cur.fetchone()[0])
        cur.close()
        return cnt
    except Exception:
        return 0
    finally:
        conn.close()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    stop_evt = threading.Event()

    def _outbox_worker():
        while not stop_evt.is_set():
            try:
                flush_outbox_once()
            except Exception:
                pass
            stop_evt.wait(1.5)

    threading.Thread(target=_outbox_worker, daemon=True).start()
    yield
    stop_evt.set()


app = FastAPI(title="ShopPulse Orders Service", version="1.0.0", lifespan=lifespan)


class OrderRequest(BaseModel):
    product_id: int = 1
    quantity: int = 1
    customer_name: str = "online-shopper"
    delivery_address: str = "Bengaluru, Karnataka"
    payment_method: str = "UPI"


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
        {
            "order_id": order_id,
            "customer_name": req.customer_name,
            "amount": total_amount,
            "payment_method": req.payment_method,
        },
    )
    payment_ms = (perf_counter() - t_pay) * 1000.0

    # 3. Persist order + transactional outbox event atomically in orders-db
    t_db = perf_counter()
    now = time.time()
    outbox_id = f"OUT-{uuid.uuid4().hex[:10].upper()}"
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(
            f"INSERT INTO orders (id, product_id, product_name, quantity, total_amount, payment_id, customer_name, delivery_address, payment_method, status, created_at) "
            f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
            (
                order_id,
                req.product_id,
                prod["name"],
                qty,
                total_amount,
                pay["payment_id"],
                req.customer_name,
                req.delivery_address,
                req.payment_method,
                "CONFIRMED",
                now,
            ),
        )
        if LEDGER_URL:
            cur.execute(
                f"INSERT INTO order_outbox (id, order_id, customer_name, amount, category, status, created_at) "
                f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                (outbox_id, order_id, req.customer_name, total_amount, "Order", "PENDING", now),
            )
        conn.commit()
        cur.close()
    finally:
        conn.close()
    db_ms = (perf_counter() - t_db) * 1000.0

    # 4. Immediate relay attempt; outbox background worker retries if Ledger is restarting/throttled
    if LEDGER_URL:
        try:
            _deliver_ledger_event(order_id, req.customer_name, total_amount, "Order")
            conn2 = _connect()
            try:
                cur2 = conn2.cursor()
                ph = "%s" if IS_POSTGRES else "?"
                cur2.execute(f"UPDATE order_outbox SET status = 'DELIVERED' WHERE id = {ph}", (outbox_id,))
                conn2.commit()
                cur2.close()
            finally:
                conn2.close()
        except Exception:
            pass

    return {
        "service": "orders-service",
        "order_id": order_id,
        "product_name": prod["name"],
        "quantity": qty,
        "total_amount": total_amount,
        "payment_id": pay["payment_id"],
        "delivery_address": req.delivery_address,
        "payment_method": req.payment_method,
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
            f"SELECT id, product_id, product_name, quantity, total_amount, payment_id, customer_name, delivery_address, payment_method, status, created_at FROM orders ORDER BY created_at DESC LIMIT {ph}",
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
        "outbox_pending": _pending_outbox_count(),
        "orders": rows,
        "processing_time_seconds": perf_counter() - start,
    }
