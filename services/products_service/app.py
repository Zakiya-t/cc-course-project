from contextlib import asynccontextmanager
from time import perf_counter
import os
import platform
import sqlite3
import time

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    psycopg2 = None

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./products.db")
IS_POSTGRES = DATABASE_URL.startswith("postgres")


def _connect():
    if IS_POSTGRES:
        return psycopg2.connect(DATABASE_URL)
    path = DATABASE_URL.replace("sqlite:///", "", 1)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(retries=20, delay=2.0):
    last_err = None
    for _ in range(retries):
        try:
            conn = _connect()
            cur = conn.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS products (
                    id INTEGER PRIMARY KEY,
                    sku TEXT NOT NULL,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    price REAL NOT NULL,
                    stock INTEGER NOT NULL,
                    rating REAL NOT NULL
                )
                """
            )
            cur.execute("SELECT COUNT(*) FROM products")
            count = cur.fetchone()[0]
            if count == 0:
                categories = ["Electronics", "Fashion", "Home", "Books", "Fitness"]
                ph = "%s" if IS_POSTGRES else "?"
                rows = [
                    (
                        i,
                        f"SP-{1000 + i}",
                        f"ShopPulse Product #{i} {categories[i % len(categories)]}",
                        categories[i % len(categories)],
                        round(9.99 + (i % 90) * 2.5, 2),
                        1000 + (i % 50),
                        round(3.5 + (i % 15) * 0.1, 1),
                    )
                    for i in range(1, 501)
                ]
                cur.executemany(
                    f"INSERT INTO products (id, sku, name, category, price, stock, rating) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                    rows,
                )
            conn.commit()
            cur.close()
            conn.close()
            return
        except Exception as exc:
            last_err = exc
            time.sleep(delay)
    raise RuntimeError(f"products-db init failed: {last_err}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    yield


app = FastAPI(title="ShopPulse Products Service", version="1.0.0", lifespan=lifespan)


class ReserveRequest(BaseModel):
    product_id: int
    quantity: int = 1


@app.get("/health")
def health():
    return {"service": "products-service", "db": "postgres" if IS_POSTGRES else "sqlite", "status": "healthy"}


@app.get("/products")
def list_products(q: str = "", category: str = "", limit: int = 25):
    start = perf_counter()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        sql = "SELECT id, sku, name, category, price, stock, rating FROM products WHERE 1=1"
        params = []
        if category:
            sql += f" AND category = {ph}"
            params.append(category)
        if q:
            sql += f" AND name LIKE {ph}"
            params.append(f"%{q}%")
        cur.execute(sql, tuple(params))
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
    finally:
        conn.close()

    scored = []
    for r in rows:
        relevance = (r["rating"] * 20.0) + (1000.0 / (r["price"] + 1.0)) + ((r["id"] * 17) % 13)
        scored.append({**r, "relevance_score": round(relevance, 3)})
    scored.sort(key=lambda x: x["relevance_score"], reverse=True)

    # Touch small working buffer to mirror catalog ranking memory usage
    buf = bytearray(1024 * 1024)
    for off in range(0, len(buf), 4096):
        buf[off] = 1

    return {
        "service": "products-service",
        "count": len(scored[:limit]),
        "items": scored[:limit],
        "processing_time_seconds": perf_counter() - start,
        "hostname": platform.node(),
    }


@app.post("/products/reserve")
def reserve_stock(req: ReserveRequest):
    start = perf_counter()
    qty = max(1, req.quantity)
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        cur.execute(f"SELECT id, sku, name, price, stock FROM products WHERE id = {ph}", (req.product_id,))
        row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Product not found")
        pid, sku, name, price, stock = row
        if stock < qty:
            # Replenish demo stock so continuous load never exhausts catalog
            cur.execute(f"UPDATE products SET stock = 1000 WHERE id = {ph}", (pid,))
            stock = 1000
        cur.execute(f"UPDATE products SET stock = {ph} WHERE id = {ph}", (stock - qty, pid))
        conn.commit()
        cur.close()
    finally:
        conn.close()

    return {
        "service": "products-service",
        "product_id": pid,
        "sku": sku,
        "name": name,
        "unit_price": float(price),
        "reserved_qty": qty,
        "processing_time_seconds": perf_counter() - start,
    }
