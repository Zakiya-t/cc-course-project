from contextlib import asynccontextmanager
from pathlib import Path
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


CATALOG_TEMPLATES = {
    "Electronics": [
        ("boAt Rockerz 450 Wireless Headphones", "boAt", "On-ear Bluetooth headphones with 15H playback", 1499.0),
        ("Noise ColorFit Pulse Smartwatch", "Noise", "Full-touch display with heart-rate and SpO2 monitor", 1799.0),
        ("Anker 65W USB-C Fast Charger", "Anker", "Compact dual-port fast charger for phones and laptops", 2499.0),
        ("Logitech MX Master 3S Mouse", "Logitech", "Ergonomic wireless mouse with silent clicks", 8995.0),
        ("SanDisk 1TB Portable NVMe SSD", "SanDisk", "High-speed USB-C external solid state drive", 9499.0),
        ("TP-Link Wi-Fi 6 Dual-Band Router", "TP-Link", "1.8 Gbps AX1800 wireless home router", 3299.0),
        ("Sony WH-CH520 Bluetooth Headphones", "Sony", "Lightweight wireless headphones with clear calls", 4490.0),
        ("Portronics Wireless Vertical Mouse", "Portronics", "2.4GHz ergonomic optical mouse", 699.0),
        ("Dell 27-inch QHD IPS Monitor", "Dell", "Sharp anti-glare display with height-adjustable stand", 24999.0),
        ("JBL Flip 6 Waterproof Speaker", "JBL", "Portable Bluetooth speaker with deep bass", 9999.0),
    ],
    "Fashion": [
        ("FabIndia Cotton Kurta", "FabIndia", "Breathable straight-fit pure cotton kurta", 1499.0),
        ("Allen Solly Cotton Polo T-Shirt", "Allen Solly", "Classic fit combed cotton polo shirt", 799.0),
        ("Wildcraft 32L Laptop Backpack", "Wildcraft", "Durable water-resistant bag with padded compartment", 1599.0),
        ("Bata Formal Leather Derby Shoes", "Bata", "Everyday formal leather lace-up shoes", 2199.0),
        ("Titan Workwear Analog Watch", "Titan", "Stainless steel dial with water resistance", 3495.0),
        ("Levi's 511 Slim Fit Jeans", "Levi's", "Stretch cotton dark indigo denim", 2299.0),
        ("Campus Running Sneakers", "Campus", "Lightweight cushioned running shoes", 1199.0),
        ("Peter England Formal Shirt", "Peter England", "Crisp slim-fit full sleeve formal shirt", 1099.0),
        ("Fastrack Polarized Sunglasses", "Fastrack", "Lightweight UV-protected metal frame", 1299.0),
        ("US Polo Assn. Quilted Jacket", "USPA", "Warm zip-front casual winter jacket", 2799.0),
    ],
    "Home": [
        ("Prestige Stainless Pressure Cooker 5L", "Prestige", "Induction-compatible deep lid steel cooker", 2199.0),
        ("Milton Thermosteel Flask 1L", "Milton", "Vacuum insulated hot & cold stainless bottle", 899.0),
        ("Philips Rapid Air Fryer 4.1L", "Philips", "Compact digital air fryer for everyday cooking", 6999.0),
        ("Havells Energy Saver Ceiling Fan", "Havells", "Quiet BLDC motor ceiling fan with remote", 3199.0),
        ("Wakefit Memory Foam Pillow", "Wakefit", "Orthopedic neck support pillow with washable cover", 1299.0),
        ("Borosil Glass Lunch Box Set", "Borosil", "3 microwave-safe borosilicate containers with bag", 1049.0),
        ("Crompton 750W Mixer Grinder", "Crompton", "3 stainless steel jars for daily grinding", 3399.0),
        ("Wipro 9W Smart Wi-Fi LED Bulb", "Wipro", "Dimmable multicolor smart bulb with app control", 599.0),
        ("Pigeon Non-Stick Cookware Set", "Pigeon", "3-piece fry pan, kadhai and flat tawa set", 1399.0),
        ("Solimo Microfiber Double Quilt", "Solimo", "Soft breathable all-season bed comforter", 1499.0),
    ],
    "Books": [
        ("Atomic Habits by James Clear", "Penguin", "Practical guide to building good daily habits", 449.0),
        ("The Psychology of Money", "Jaico", "Timeless lessons on wealth and financial decisions", 299.0),
        ("Designing Data-Intensive Applications", "O'Reilly", "Core principles behind scalable distributed systems", 1749.0),
        ("Wings of Fire", "Universities Press", "Autobiography of Dr. A. P. J. Abdul Kalam", 275.0),
        ("Clean Architecture", "Pearson", "Software structure and microservices design guide", 999.0),
        ("Kubernetes: Up and Running", "O'Reilly", "Practical guide to containerized cloud infrastructure", 1599.0),
        ("Ikigai: The Japanese Secret", "Penguin", "Finding purpose and balance in everyday life", 349.0),
        ("Deep Work by Cal Newport", "Piatkus", "Focused work habits in a distracted world", 399.0),
        ("System Design Interview Guide", "ByteByteGo", "Architecture patterns for modern backend services", 1699.0),
        ("Rich Dad Poor Dad", "Plata", "Foundational personal finance paperback", 349.0),
    ],
    "Fitness": [
        ("Boldfit 6mm Yoga Mat", "Boldfit", "Non-slip EVA exercise mat with carry strap", 549.0),
        ("Strauss Adjustable Dumbbell Pair 10kg", "Strauss", "Cast-iron weight plates for home strength training", 1899.0),
        ("Yonex Graphite Badminton Racquet", "Yonex", "Lightweight high-tension badminton racquet", 1799.0),
        ("MuscleBlaze Whey Protein 1kg", "MuscleBlaze", "Daily protein supplement in rich milk chocolate", 2299.0),
        ("Nivia Storm Football (Size 5)", "Nivia", "All-weather moulded rubber practice football", 449.0),
        ("Cockatoo Speed Skipping Rope", "Cockatoo", "Ball-bearing steel cable jump rope", 299.0),
        ("Fitbit Inspire 3 Activity Tracker", "Fitbit", "10-day battery fitness and sleep tracker", 7999.0),
        ("Lifelong Resistance Loop Bands", "Lifelong", "Set of 5 natural latex strength bands", 499.0),
        ("Kore 20kg Home Gym Combo", "Kore", "Dumbbells, curl rod and weight plates kit", 1699.0),
        ("Tynor Knee Support (Pair)", "Tynor", "Compression sleeve support for running and workouts", 529.0),
    ],
}


def _build_seed_rows():
    categories = ["Electronics", "Fashion", "Home", "Books", "Fitness"]
    rows = []
    for i in range(1, 501):
        cat = categories[(i - 1) % len(categories)]
        templates = CATALOG_TEMPLATES[cat]
        idx = ((i - 1) // len(categories)) % len(templates)
        edition = ((i - 1) // (len(categories) * len(templates))) + 1
        base_name, brand, desc, price = templates[idx]
        suffix = f" ({['v2', 'Plus', 'Pro', 'Max', 'Lite', 'SE', 'Edition-2', 'Series-2', 'Classic', 'Studio'][edition - 1]})" if edition > 1 else ""
        price_val = round(price + ((edition - 1) * 50.0), 0)
        rows.append((
            i,
            f"SP-{1000 + i}",
            f"{base_name}{suffix}",
            cat,
            brand,
            desc,
            float(price_val),
            120 + (i % 80),
            round(3.9 + (i % 11) * 0.1, 1),
        ))
    return rows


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
                "ALTER TABLE products ADD COLUMN brand TEXT NOT NULL DEFAULT 'ShopPulse'",
                "ALTER TABLE products ADD COLUMN description TEXT NOT NULL DEFAULT ''",
            ):
                try:
                    cur.execute(col_sql)
                    conn.commit()
                except Exception:
                    conn.rollback()

            cur.execute("SELECT COUNT(*) FROM products")
            count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM products WHERE name LIKE 'ShopPulse Product #%' OR description = ''")
            legacy_count = cur.fetchone()[0]
            ph = "%s" if IS_POSTGRES else "?"

            if count == 0:
                rows = _build_seed_rows()
                cur.executemany(
                    f"INSERT INTO products (id, sku, name, category, brand, description, price, stock, rating) "
                    f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})",
                    rows,
                )
            elif legacy_count > 0:
                rows = _build_seed_rows()
                cur.executemany(
                    f"UPDATE products SET sku={ph}, name={ph}, category={ph}, brand={ph}, description={ph}, "
                    f"price={ph}, stock={ph}, rating={ph} WHERE id={ph}",
                    [(sku, name, cat, brand, desc, price, stock, rating, pid)
                     for (pid, sku, name, cat, brand, desc, price, stock, rating) in rows],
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
def list_products(q: str = "", category: str = "", sort: str = "featured", limit: int = 25):
    start = perf_counter()
    conn = _connect()
    try:
        cur = conn.cursor()
        ph = "%s" if IS_POSTGRES else "?"
        sql = "SELECT id, sku, name, category, brand, description, price, stock, rating FROM products WHERE 1=1"
        params = []
        if category:
            sql += f" AND category = {ph}"
            params.append(category)
        if q:
            like_op = "ILIKE" if IS_POSTGRES else "LIKE"
            sql += f" AND (name {like_op} {ph} OR brand {like_op} {ph} OR description {like_op} {ph})"
            pattern = f"%{q}%"
            params.extend([pattern, pattern, pattern])
        cur.execute(sql, tuple(params))
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        cur.close()
    finally:
        conn.close()

    scored = []
    for r in rows:
        relevance = (r["rating"] * 20.0) + (15000.0 / (r["price"] + 100.0)) + ((r["id"] * 17) % 13)
        scored.append({**r, "relevance_score": round(relevance, 3)})

    if sort == "price_asc":
        scored.sort(key=lambda x: x["price"])
    elif sort == "price_desc":
        scored.sort(key=lambda x: x["price"], reverse=True)
    elif sort == "rating":
        scored.sort(key=lambda x: x["rating"], reverse=True)
    else:
        scored.sort(key=lambda x: x["relevance_score"], reverse=True)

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
