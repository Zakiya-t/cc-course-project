from collections import deque
from time import perf_counter
import json
import os
import platform
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

PRODUCTS_URL = os.getenv("PRODUCTS_URL", "http://products-service:8001").rstrip("/")
ORDERS_URL = os.getenv("ORDERS_URL", "http://orders-service:8002").rstrip("/")
PAYMENT_URL = os.getenv("PAYMENT_URL", "http://payment-service:8003").rstrip("/")
LEDGER_URL = os.getenv("LEDGER_URL", "http://ledger-analytics-service:8004").rstrip("/")

app = FastAPI(
    title="ShopPulse API Gateway (Microservices Entrypoint)",
    description="Routes traffic across independent products, orders, payment, and ledger microservices.",
    version="3.0.0",
)

_metrics_lock = threading.Lock()
_history = deque(maxlen=600)
_total_requests = 0
_total_orders = 0
_total_errors = 0


def _record(endpoint: str, latency_ms: float, is_order: bool = False, error: bool = False):
    global _total_requests, _total_orders, _total_errors
    with _metrics_lock:
        _total_requests += 1
        if is_order and not error:
            _total_orders += 1
        if error:
            _total_errors += 1
        _history.append((time.time(), endpoint, latency_ms, error))


def _forward_json(url: str, method: str = "GET", body: dict = None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise HTTPException(status_code=exc.code, detail=exc.read().decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gateway error contacting {url}: {exc}")


class OrderRequest(BaseModel):
    product_id: int = 1
    quantity: int = 1
    customer_name: str = "Aarav Sharma"
    delivery_address: str = "42 MG Road, Bengaluru 560001"
    payment_method: str = "UPI"


@app.get("/")
def home():
    return {
        "application": "ShopPulse Microservices E-Commerce",
        "architecture": "4-microservices + 4-separate-postgres-dbs",
        "services": {
            "gateway": "api-gateway (:8000)",
            "products": f"{PRODUCTS_URL} -> products-db",
            "orders": f"{ORDERS_URL} -> orders-db",
            "payment": f"{PAYMENT_URL} -> payments-db",
            "ledger_analytics": f"{LEDGER_URL} -> ledger-db",
        },
        "endpoints": ["/store", "/api/products", "/api/orders", "/api/payments", "/api/ledger", "/api/summary"],
    }


@app.get("/health")
def health():
    return {"service": "api-gateway", "status": "healthy"}


@app.get("/api/products")
def api_products(q: str = "", category: str = "", sort: str = "featured", limit: int = 25):
    start = perf_counter()
    params = urllib.parse.urlencode({"q": q, "category": category, "sort": sort, "limit": limit})
    try:
        res = _forward_json(f"{PRODUCTS_URL}/products?{params}")
        elapsed = perf_counter() - start
        _record("/api/products", elapsed * 1000.0)
        res["gateway_processing_time_seconds"] = elapsed
        return res
    except Exception:
        _record("/api/products", (perf_counter() - start) * 1000.0, error=True)
        raise


@app.post("/api/orders")
def api_create_order(order: OrderRequest):
    start = perf_counter()
    try:
        res = _forward_json(f"{ORDERS_URL}/orders", method="POST", body=order.model_dump())
        elapsed = perf_counter() - start
        _record("/api/orders", elapsed * 1000.0, is_order=True)
        res["gateway_processing_time_seconds"] = elapsed
        res["processing_time_seconds"] = elapsed
        return res
    except Exception:
        _record("/api/orders", (perf_counter() - start) * 1000.0, is_order=True, error=True)
        raise


@app.get("/api/orders")
def api_list_orders(limit: int = Query(default=20, le=200)):
    start = perf_counter()
    try:
        res = _forward_json(f"{ORDERS_URL}/orders?limit={limit}")
        elapsed = perf_counter() - start
        _record("/api/orders", elapsed * 1000.0)
        return res
    except Exception:
        _record("/api/orders", (perf_counter() - start) * 1000.0, error=True)
        raise


@app.get("/api/payments")
def api_list_payments(limit: int = Query(default=20, le=200)):
    start = perf_counter()
    try:
        res = _forward_json(f"{PAYMENT_URL}/payments?limit={limit}")
        _record("/api/payments", (perf_counter() - start) * 1000.0)
        return res
    except Exception:
        _record("/api/payments", (perf_counter() - start) * 1000.0, error=True)
        raise


@app.get("/api/ledger")
def api_list_ledger(limit: int = Query(default=20, le=200)):
    return _forward_json(f"{LEDGER_URL}/ledger?limit={limit}")


@app.post("/api/ledger/jobs/start")
def api_start_ledger_job(mode: str = "cpu", workers: int = 8, records: int = 25000):
    params = urllib.parse.urlencode({"mode": mode, "workers": workers, "records": records})
    return _forward_json(f"{LEDGER_URL}/jobs/start?{params}", method="POST")


@app.get("/api/ledger/jobs/status")
def api_ledger_job_status():
    return _forward_json(f"{LEDGER_URL}/jobs/status")


@app.post("/api/ledger/jobs/stop")
def api_stop_ledger_job():
    return _forward_json(f"{LEDGER_URL}/jobs/stop", method="POST")


@app.get("/api/summary")
def api_summary():
    now = time.time()
    with _metrics_lock:
        recent = [item for item in _history if now - item[0] <= 10.0]
        total_req = _total_requests
        total_ord = _total_orders
        total_err = _total_errors

    latencies = sorted(item[2] for item in recent)
    rps = round(len(recent) / 10.0, 2)
    p50 = round(latencies[len(latencies) // 2], 2) if latencies else 0.0
    p95 = round(latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))], 2) if latencies else 0.0
    err_rate = round((total_err / total_req) * 100.0, 2) if total_req else 0.0

    return {
        "application": "ShopPulse Microservices E-Commerce",
        "rps": rps,
        "p50_latency_ms": p50,
        "p95_latency_ms": p95,
        "total_requests": total_req,
        "total_orders": total_ord,
        "error_rate_percent": err_rate,
        "hostname": platform.node(),
    }


@app.get("/work/network")
def network_feed(size_kb: int = 256):
    start = perf_counter()
    payload = ("N" * max(1, size_kb * 1024)).encode("ascii")
    return Response(
        content=payload,
        media_type="application/octet-stream",
        headers={"X-Processing-Time-Seconds": f"{perf_counter() - start:.6f}"},
    )


@app.get("/store", response_class=HTMLResponse)
def storefront():
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>ShopPulse | Online Store</title>
<style>
  :root {
    --bg: #f4f6fb; --card: #ffffff; --text: #0f172a; --muted: #64748b;
    --nav: #0f172a; --subnav: #1e293b; --primary: #2563eb; --primary-h: #1d4ed8;
    --accent: #38bdf8; --border: #e2e8f0; --ok: #16a34a; --danger: #dc2626;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Segoe UI', system-ui, -apple-system, sans-serif; }
  body { background: var(--bg); color: var(--text); }

  .navbar {
    background: var(--nav); color: #fff; padding: 12px 24px;
    display: flex; flex-wrap: wrap; align-items: center; gap: 16px;
  }
  .brand { font-size: 23px; font-weight: 800; color: #fff; letter-spacing: -0.4px; cursor: pointer; }
  .brand span { color: var(--accent); }

  .search-wrap { display: flex; flex: 1; min-width: 240px; max-width: 620px; border-radius: 8px; overflow: hidden; }
  .search-wrap select {
    border: none; padding: 10px 12px; background: #e2e8f0; font-size: 13px; color: #0f172a; outline: none;
    border-right: 1px solid #cbd5e1;
  }
  .search-wrap input {
    flex: 1; border: none; padding: 10px 14px; font-size: 14px; outline: none;
  }
  .search-wrap button {
    border: none; padding: 10px 18px; background: var(--primary); color: #fff; font-weight: 600; cursor: pointer;
  }
  .search-wrap button:hover { background: var(--primary-h); }

  .nav-actions { display: flex; gap: 8px; align-items: center; margin-left: auto; flex-wrap: wrap; }
  .nav-btn {
    background: transparent; border: 1px solid #334155; color: #e2e8f0; padding: 8px 13px;
    border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 13px; text-decoration: none;
  }
  .nav-btn:hover { border-color: var(--accent); color: #fff; }
  .nav-btn.active { background: var(--primary); border-color: var(--primary); color: #fff; }
  .ops-btn {
    background: #1e293b; border: 1px solid #38bdf8; color: #bae6fd; padding: 8px 13px;
    border-radius: 8px; font-weight: 600; font-size: 13px; text-decoration: none;
  }
  .ops-btn:hover { background: #0369a1; color: #fff; }

  .subnav {
    background: var(--subnav); color: #fff; padding: 8px 24px;
    display: flex; flex-wrap: wrap; gap: 8px; align-items: center;
  }
  .cat-pill {
    background: transparent; border: 1px solid transparent; color: #cbd5e1; padding: 5px 12px;
    border-radius: 99px; cursor: pointer; font-size: 13px; font-weight: 500;
  }
  .cat-pill:hover, .cat-pill.active { background: rgba(56, 189, 248, 0.16); border-color: var(--accent); color: #fff; }

  .hero {
    background: linear-gradient(120deg, #1e293b 0%, #1d4ed8 100%);
    color: #fff; padding: 18px 24px;
  }
  .hero h1 { font-size: 20px; font-weight: 700; }
  .hero p { font-size: 13.5px; color: #dbeafe; margin-top: 4px; }

  .container { max-width: 1340px; margin: 18px auto; padding: 0 18px 36px; }
  .shop-layout { display: grid; grid-template-columns: 2.3fr 1fr; gap: 18px; align-items: start; }
  @media (max-width: 960px) { .shop-layout { grid-template-columns: 1fr; } }

  .card {
    background: var(--card); border: 1px solid var(--border); border-radius: 12px;
    padding: 18px; box-shadow: 0 1px 3px rgba(15,23,42,0.05);
  }
  .toolbar {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 10px; margin-bottom: 14px; padding-bottom: 10px; border-bottom: 1px solid var(--border);
  }
  .toolbar select {
    padding: 6px 10px; border: 1px solid var(--border); border-radius: 6px; font-size: 13px; background: #f8fafc;
  }

  .prod-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(225px, 1fr)); gap: 14px; }
  .prod-card {
    border: 1px solid var(--border); border-radius: 10px; padding: 14px; background: #fff;
    display: flex; flex-direction: column; justify-content: space-between; gap: 10px;
    transition: box-shadow 0.15s ease;
  }
  .prod-card:hover { box-shadow: 0 8px 20px rgba(15,23,42,0.08); }
  .prod-art {
    height: 96px; border-radius: 8px; background: #f8fafc; display: flex; align-items: center; justify-content: center;
  }
  .brand-row { display: flex; justify-content: space-between; align-items: center; font-size: 11.5px; color: var(--muted); }
  .cat-tag { background: #eff6ff; color: var(--primary); padding: 2px 8px; border-radius: 99px; font-weight: 600; }
  .prod-title { font-size: 14.5px; font-weight: 700; line-height: 1.3; color: var(--text); margin-top: 6px; }
  .prod-desc { font-size: 12px; color: var(--muted); margin-top: 4px; line-height: 1.35; }
  .meta-row { display: flex; justify-content: space-between; font-size: 12px; margin-top: 6px; }
  .rating-txt { color: #b45309; font-weight: 600; }
  .stock-txt { color: var(--ok); font-weight: 600; }
  .inr-price { font-size: 19px; font-weight: 800; color: var(--text); margin-top: 4px; }

  .btn-row { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-top: 8px; }
  .btn-outline {
    background: #eff6ff; border: 1px solid #bfdbfe; color: var(--primary); padding: 8px 10px;
    border-radius: 8px; font-weight: 600; font-size: 12.5px; cursor: pointer;
  }
  .btn-outline:hover { background: #dbeafe; }
  .btn-primary {
    background: var(--primary); border: none; color: #fff; padding: 8px 10px;
    border-radius: 8px; font-weight: 600; font-size: 12.5px; cursor: pointer;
  }
  .btn-primary:hover { background: var(--primary-h); }
  .btn-primary:disabled { opacity: 0.6; cursor: wait; }

  .cart-sticky { position: sticky; top: 14px; }
  .cart-item {
    display: flex; justify-content: space-between; align-items: center; gap: 8px;
    padding: 10px 0; border-bottom: 1px solid var(--border); font-size: 13px;
  }
  .qty-ctrl { display: inline-flex; align-items: center; gap: 6px; margin-top: 4px; }
  .qty-btn {
    width: 22px; height: 22px; border-radius: 4px; border: 1px solid var(--border);
    background: #f1f5f9; cursor: pointer; font-weight: 700;
  }
  .field-label { font-size: 12px; font-weight: 600; color: var(--muted); margin-bottom: 3px; display: block; }
  .field { width: 100%; padding: 8px 10px; border: 1px solid var(--border); border-radius: 8px; font-size: 13.5px; }
  .summary-total {
    display: flex; justify-content: space-between; font-size: 17px; font-weight: 800;
    margin-top: 10px; padding-top: 10px; border-top: 1px solid var(--border);
  }
  .receipt {
    margin-top: 14px; padding: 13px 14px; border-radius: 8px; background: #f0fdf4;
    border: 1px solid #86efac; font-size: 13px; display: none; line-height: 1.55;
  }
  table { width: 100%; border-collapse: collapse; font-size: 13px; margin-top: 12px; }
  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 700; background: #f8fafc; }
  .status-pill { background: #dcfce7; color: var(--ok); padding: 3px 10px; border-radius: 99px; font-size: 11.5px; font-weight: 700; }
  .hidden { display: none; }
</style>
</head>
<body>

<div class="navbar">
  <div class="brand" onclick="showTab('shop')">Shop<span>Pulse</span></div>
  <div class="search-wrap">
    <select id="cat-select" onchange="selectCategory(this.value)">
      <option value="">All Categories</option>
      <option value="Electronics">Electronics</option>
      <option value="Fashion">Fashion</option>
      <option value="Home">Home</option>
      <option value="Books">Books</option>
      <option value="Fitness">Fitness</option>
    </select>
    <input type="text" id="q-input" placeholder="Search products by name, brand, or keyword..." onkeydown="if(event.key==='Enter')searchProducts()" />
    <button onclick="searchProducts()">Search</button>
  </div>
  <div class="nav-actions">
    <button id="btn-shop" class="nav-btn active" onclick="showTab('shop')">Store</button>
    <button id="btn-orders" class="nav-btn" onclick="showTab('orders')">My Orders</button>
    <button id="btn-ledger" class="nav-btn" onclick="showTab('ledger')">Ledger</button>
    <button class="nav-btn" onclick="scrollToCart()">Cart (<span id="cart-badge">0</span>)</button>
    <a class="ops-btn" href="http://127.0.0.1:8090" title="Go to Backend Agent & Cluster Dashboard">&larr; Ops Dashboard</a>
  </div>
</div>

<div class="subnav" id="cat-pills">
  <button class="cat-pill active" onclick="selectCategory('')">All</button>
  <button class="cat-pill" onclick="selectCategory('Electronics')">Electronics</button>
  <button class="cat-pill" onclick="selectCategory('Fashion')">Fashion</button>
  <button class="cat-pill" onclick="selectCategory('Home')">Home</button>
  <button class="cat-pill" onclick="selectCategory('Books')">Books</button>
  <button class="cat-pill" onclick="selectCategory('Fitness')">Fitness</button>
</div>

<div class="hero">
  <h1>ShopPulse Store</h1>
  <p>Browse real catalog inventory, add items to your cart, complete payment, and track your orders.</p>
</div>

<div class="container">
  <div id="tab-shop" class="shop-layout">
    <div class="card">
      <div class="toolbar">
        <div>
          <h3 id="results-title">Products</h3>
          <span id="search-status" style="font-size:12.5px;color:var(--muted);">Loading products...</span>
        </div>
        <div>
          <label style="font-size:12.5px;color:var(--muted);margin-right:6px;">Sort:</label>
          <select id="sort-select" onchange="searchProducts()">
            <option value="featured">Featured</option>
            <option value="price_asc">Price: Low to High</option>
            <option value="price_desc">Price: High to Low</option>
            <option value="rating">Top Rated</option>
          </select>
        </div>
      </div>
      <div class="prod-grid" id="prod-grid"></div>
    </div>

    <div class="card cart-sticky" id="cart-panel">
      <h3 style="margin-bottom:10px;">Shopping Cart &amp; Checkout</h3>
      <div id="cart-items"><div style="color:var(--muted);font-size:13px;padding:10px 0;">Your cart is empty. Add products from the catalog.</div></div>

      <div class="summary-total"><span>Order Total</span><span id="cart-total">&#8377;0</span></div>

      <div style="margin-top:14px;display:flex;flex-direction:column;gap:9px;">
        <div>
          <label class="field-label">Customer Name</label>
          <input class="field" type="text" id="cust-name" value="Aarav Sharma" placeholder="Enter full name" />
        </div>
        <div>
          <label class="field-label">Delivery Address</label>
          <input class="field" type="text" id="cust-addr" value="42 MG Road, Bengaluru 560001" placeholder="Enter delivery address" />
        </div>
        <div>
          <label class="field-label">Payment Method</label>
          <select class="field" id="pay-method">
            <option value="UPI">UPI (GPay / PhonePe / Paytm)</option>
            <option value="Card">Credit / Debit Card</option>
            <option value="NetBanking">Net Banking</option>
            <option value="Cash on Delivery">Cash on Delivery</option>
          </select>
        </div>
        <button id="pay-btn" class="btn-primary" onclick="checkoutCart()" style="width:100%;padding:11px;font-size:14px;margin-top:4px;">Place Order &amp; Pay &#8377;0</button>
      </div>
      <div id="receipt" class="receipt"></div>
    </div>
  </div>

  <div id="tab-orders" class="card hidden">
    <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;">
      <div>
        <h3>My Orders</h3>
        <p style="font-size:12.5px;color:var(--muted);margin-top:2px;">Confirmed orders fetched live from the order service</p>
      </div>
      <button class="btn-primary" onclick="loadOrders()">Refresh Orders</button>
    </div>
    <table>
      <thead>
        <tr>
          <th>Order ID</th>
          <th>Customer</th>
          <th>Product</th>
          <th>Qty</th>
          <th>Total Paid</th>
          <th>Payment</th>
          <th>Delivery Address</th>
          <th>Status</th>
        </tr>
      </thead>
      <tbody id="orders-body"></tbody>
    </table>
  </div>

  <div id="tab-ledger" class="hidden">
    <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:14px;margin-bottom:16px;">
      <div class="card">
        <div style="font-size:12px;color:var(--muted);font-weight:600;">TOTAL LEDGER REVENUE</div>
        <div id="ldg-rev" style="font-size:24px;font-weight:800;margin-top:4px;">&#8377;0</div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--muted);font-weight:600;">FINANCIAL RECORDS</div>
        <div id="ldg-cnt" style="font-size:24px;font-weight:800;margin-top:4px;">0</div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--muted);font-weight:600;">AVG TRANSACTION VALUE</div>
        <div id="ldg-avg" style="font-size:24px;font-weight:800;margin-top:4px;">&#8377;0</div>
      </div>
      <div class="card">
        <div style="font-size:12px;color:var(--muted);font-weight:600;">BATCH ANALYTICS ENGINE</div>
        <div id="ldg-job-badge" style="font-size:15px;font-weight:700;color:var(--ok);margin-top:6px;">IDLE</div>
      </div>
    </div>

    <div class="shop-layout">
      <div style="display:flex;flex-direction:column;gap:16px;">
        <div class="card">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;">
            <h3>Sales Analytics by Category</h3>
            <button class="btn-outline" onclick="loadLedger()">Refresh Ledger</button>
          </div>
          <div id="ldg-cats" style="display:flex;flex-direction:column;gap:10px;"></div>
        </div>

        <div class="card">
          <div style="display:flex;justify-content:space-between;align-items:center;">
            <div>
              <h3>Recent Financial Ledger Records</h3>
              <p style="font-size:12.5px;color:var(--muted);margin-top:2px;">Live transaction audit entries recorded from Store orders</p>
            </div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Ledger ID</th>
                <th>Order ID</th>
                <th>Customer</th>
                <th>Category</th>
                <th>Amount</th>
              </tr>
            </thead>
            <tbody id="ldg-body"></tbody>
          </table>
        </div>
      </div>

      <div class="card cart-sticky">
        <h3 style="margin-bottom:6px;">Ledger Batch Operations</h3>
        <p style="font-size:12.5px;color:var(--muted);margin-bottom:12px;">Trigger background financial processing jobs on the Ledger service, then monitor resource impact in Ops Dashboard.</p>
        <div style="display:flex;flex-direction:column;gap:10px;">
          <div>
            <label class="field-label">Batch Job Type</label>
            <select class="field" id="ldg-mode">
              <option value="cpu">Sales Analytics &amp; Tax Aggregation (CPU)</option>
              <option value="memory">Purchase History In-Memory Cache (Memory)</option>
              <option value="disk">Bulk CSV Receipt Audit Export (Disk I/O)</option>
              <option value="network">Ledger &amp; Catalog Feed Sync (Network)</option>
            </select>
          </div>
          <div>
            <label class="field-label">Records to Process: <b id="ldg-rec-lbl">50,000</b></label>
            <input id="ldg-rec" type="range" min="1000" max="100000" step="1000" value="50000" oninput="document.getElementById('ldg-rec-lbl').textContent=Number(this.value).toLocaleString('en-IN')" style="width:100%;" />
          </div>
          <div>
            <label class="field-label">Parallel Worker Processes</label>
            <select class="field" id="ldg-wrk">
              <option value="4">4 Workers (Moderate)</option>
              <option value="8">8 Workers (High)</option>
              <option value="16" selected>16 Workers (Heavy Batch)</option>
              <option value="24">24 Workers (Peak Load)</option>
            </select>
          </div>
          <div class="btn-row">
            <button class="btn-primary" onclick="startLedgerBatch()">Run Batch Job</button>
            <button class="btn-outline" onclick="stopLedgerBatch()">Stop Job</button>
          </div>
          <div id="ldg-run-msg" style="font-size:12.5px;color:var(--muted);padding:8px 10px;background:#f8fafc;border:1px solid var(--border);border-radius:8px;">
            Ready to process Ledger records.
          </div>
          <a class="btn-primary" href="http://127.0.0.1:8090" style="text-align:center;text-decoration:none;display:block;">Open Ops Agent Dashboard &rarr;</a>
        </div>
      </div>
    </div>
  </div>
</div>

<script>
let cart = [];

function formatINR(val) {
  return '&#8377;' + Math.round(Number(val || 0)).toLocaleString('en-IN');
}

function scrollToCart() {
  showTab('shop');
  document.getElementById('cart-panel').scrollIntoView({ behavior: 'smooth' });
}

function catIconSvg(cat) {
  const icons = {
    Electronics: '<svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#2563eb" stroke-width="1.7"><path d="M3 14v3a2 2 0 0 0 2 2h1a1 1 0 0 0 1-1v-4a1 1 0 0 0-1-1H4a1 1 0 0 0-1 1Zm14 0v4a1 1 0 0 0 1 1h1a2 2 0 0 0 2-2v-3a1 1 0 0 0-1-1h-2a1 1 0 0 0-1 1Z"/><path d="M3 14a9 9 0 0 1 18 0"/></svg>',
    Fashion: '<svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#be185d" stroke-width="1.7"><path d="M16 4l4 3-2 4-2-1v10H8V10l-2 1-2-4 4-3 2 2h4l2-2z"/></svg>',
    Home: '<svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#d97706" stroke-width="1.7"><path d="M3 10.5 12 3l9 7.5V20a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1v-9.5Z"/></svg>',
    Books: '<svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#059669" stroke-width="1.7"><path d="M4 19.5A2.5 2.5 0 0 1 6.5 17H20"/><path d="M6.5 2H20v20H6.5A2.5 2.5 0 0 1 4 19.5v-15A2.5 2.5 0 0 1 6.5 2z"/></svg>',
    Fitness: '<svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#7c3aed" stroke-width="1.7"><path d="M6 7v10M18 7v10M3 9v6M21 9v6M6 12h12"/></svg>'
  };
  return icons[cat] || icons.Electronics;
}

function showTab(name) {
  document.getElementById('tab-shop').classList.toggle('hidden', name !== 'shop');
  document.getElementById('tab-orders').classList.toggle('hidden', name !== 'orders');
  document.getElementById('tab-ledger').classList.toggle('hidden', name !== 'ledger');
  document.getElementById('btn-shop').classList.toggle('active', name === 'shop');
  document.getElementById('btn-orders').classList.toggle('active', name === 'orders');
  document.getElementById('btn-ledger').classList.toggle('active', name === 'ledger');
  if (name === 'orders') loadOrders();
  if (name === 'ledger') loadLedger();
}

function selectCategory(cat) {
  document.getElementById('cat-select').value = cat;
  document.querySelectorAll('#cat-pills .cat-pill').forEach(btn => {
    const label = btn.textContent === 'All' ? '' : btn.textContent;
    btn.classList.toggle('active', label === cat);
  });
  showTab('shop');
  searchProducts();
}

async function searchProducts() {
  const q = document.getElementById('q-input').value;
  const cat = document.getElementById('cat-select').value;
  const sort = document.getElementById('sort-select').value;
  document.getElementById('search-status').textContent = 'Loading from catalog...';
  try {
    const res = await fetch(`/api/products?q=${encodeURIComponent(q)}&category=${encodeURIComponent(cat)}&sort=${encodeURIComponent(sort)}&limit=16`);
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || 'Catalog service is starting, please retry');
    document.getElementById('results-title').textContent = cat ? `${cat}` : (q ? `Results for "${q}"` : 'Featured Products');
    document.getElementById('search-status').textContent = `Showing ${data.count ?? 0} items`;

    document.getElementById('prod-grid').innerHTML = (data.items || []).map(p => `
      <div class="prod-card">
        <div>
          <div class="prod-art">${catIconSvg(p.category)}</div>
          <div class="brand-row" style="margin-top:8px;">
            <span class="cat-tag">${p.category}</span>
            <span>${p.brand || ''}</span>
          </div>
          <div class="prod-title">${p.name}</div>
          <div class="prod-desc">${p.description || ''}</div>
        </div>
        <div>
          <div class="meta-row">
            <span class="rating-txt">&#9733; ${p.rating}</span>
            <span class="stock-txt">Stock: ${p.stock}</span>
          </div>
          <div class="inr-price">${formatINR(p.price)}</div>
          <div class="btn-row">
            <button class="btn-outline" onclick='addToCart(${p.id}, ${JSON.stringify(p.name)}, ${p.price})'>Add to Cart</button>
            <button class="btn-primary" onclick='buyNow(${p.id}, ${JSON.stringify(p.name)}, ${p.price})'>Buy Now</button>
          </div>
        </div>
      </div>
    `).join('');
  } catch (err) {
    document.getElementById('search-status').textContent = 'Catalog temporarily unavailable: ' + err.message;
  }
}

function addToCart(id, name, price) {
  const existing = cart.find(x => x.id === id);
  if (existing) existing.qty += 1;
  else cart.push({ id, name, price, qty: 1 });
  renderCart();
}

function buyNow(id, name, price) {
  addToCart(id, name, price);
  document.getElementById('cart-panel').scrollIntoView({ behavior: 'smooth' });
}

function changeQty(id, delta) {
  const item = cart.find(x => x.id === id);
  if (!item) return;
  item.qty += delta;
  if (item.qty <= 0) cart = cart.filter(x => x.id !== id);
  renderCart();
}

function removeFromCart(id) {
  cart = cart.filter(x => x.id !== id);
  renderCart();
}

function renderCart() {
  const count = cart.reduce((s, x) => s + x.qty, 0);
  document.getElementById('cart-badge').textContent = count;
  const box = document.getElementById('cart-items');
  if (!cart.length) {
    box.innerHTML = '<div style="color:var(--muted);font-size:13px;padding:10px 0;">Your cart is empty. Add products from the catalog.</div>';
    document.getElementById('cart-total').innerHTML = '&#8377;0';
    document.getElementById('pay-btn').innerHTML = 'Place Order &amp; Pay &#8377;0';
    return;
  }
  let total = 0;
  box.innerHTML = cart.map(item => {
    total += item.price * item.qty;
    return `<div class="cart-item">
      <div style="flex:1;">
        <div style="font-weight:600;line-height:1.25;">${item.name}</div>
        <div class="qty-ctrl">
          <button class="qty-btn" onclick="changeQty(${item.id}, -1)">-</button>
          <span>${item.qty}</span>
          <button class="qty-btn" onclick="changeQty(${item.id}, 1)">+</button>
          <a href="#" onclick="removeFromCart(${item.id});return false;" style="color:var(--danger);font-size:12px;margin-left:6px;text-decoration:none;">Remove</a>
        </div>
      </div>
      <div style="font-weight:700;white-space:nowrap;">${formatINR(item.price * item.qty)}</div>
    </div>`;
  }).join('');

  document.getElementById('cart-total').innerHTML = formatINR(total);
  document.getElementById('pay-btn').innerHTML = `Place Order &amp; Pay ${formatINR(total)}`;
}

async function checkoutCart() {
  if (!cart.length) { alert('Please add at least one product to your cart.'); return; }
  const btn = document.getElementById('pay-btn');
  const customer = document.getElementById('cust-name').value.trim() || 'Aarav Sharma';
  const address = document.getElementById('cust-addr').value.trim() || 'Bengaluru';
  const method = document.getElementById('pay-method').value;
  const rec = document.getElementById('receipt');

  btn.disabled = true;
  btn.textContent = 'Processing Payment...';
  rec.style.display = 'block';
  rec.innerHTML = 'Confirming order and authorizing payment...';

  try {
    const results = [];
    for (const item of cart) {
      const res = await fetch('/api/orders', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          product_id: item.id,
          quantity: item.qty,
          customer_name: customer,
          delivery_address: address,
          payment_method: method,
        }),
      });
      if (!res.ok) throw new Error('Order could not be completed');
      results.push(await res.json());
    }
    const paidSum = results.reduce((s, r) => s + Number(r.total_amount || 0), 0);
    const lines = results.map(r => `<div>&bull; <b>${r.order_id}</b> &mdash; ${r.product_name} (&times;${r.quantity}) | Ref: <b>${r.payment_id}</b></div>`).join('');
    rec.innerHTML = `
      <strong style="color:#16a34a;font-size:14px;">&#10004; Order Confirmed! Thank you, ${customer}.</strong><br/>
      <div>Address: <b>${address}</b></div>
      <div>Paid via: <b>${method}</b> &bull; Total Paid: <b>${formatINR(paidSum)}</b></div>
      <div style="margin-top:6px;">${lines}</div>
    `;
    cart = [];
    renderCart();
    searchProducts();
  } catch (err) {
    rec.innerHTML = `<strong style="color:var(--danger);">Payment / Order Error:</strong> ${err.message}`;
  } finally {
    btn.disabled = false;
    renderCart();
  }
}

async function loadOrders() {
  const d = await (await fetch('/api/orders?limit=25')).json();
  document.getElementById('orders-body').innerHTML = (d.orders || []).map(o =>
    `<tr>
      <td><b>${o.id}</b></td>
      <td>${o.customer_name}</td>
      <td>${o.product_name}</td>
      <td>${o.quantity}</td>
      <td><b>${formatINR(o.total_amount)}</b></td>
      <td>${o.payment_method || 'UPI'}<br/><span style="font-size:11.5px;color:#64748b;">${o.payment_id}</span></td>
      <td style="font-size:12px;">${o.delivery_address || 'Bengaluru'}</td>
      <td><span class="status-pill">${o.status}</span></td>
    </tr>`
  ).join('');
}

async function loadLedger() {
  try {
    const d = await (await fetch('/api/ledger?limit=30')).json();
    document.getElementById('ldg-rev').innerHTML = formatINR(d.total_revenue || 0);
    document.getElementById('ldg-cnt').textContent = (d.total_count ?? d.count ?? 0).toLocaleString('en-IN');
    document.getElementById('ldg-avg').innerHTML = formatINR(d.avg_amount || 0);

    const js = d.job_status || {};
    const jobBadge = document.getElementById('ldg-job-badge');
    if (js.active_mode && js.active_mode !== 'idle') {
      jobBadge.style.color = '#d97706';
      jobBadge.textContent = `${js.active_mode.toUpperCase()} (${(js.records_processed || 0).toLocaleString('en-IN')} rows | ${js.alive_workers || 0} workers)`;
    } else {
      jobBadge.style.color = '#16a34a';
      jobBadge.textContent = 'IDLE';
    }

    const cats = d.category_breakdown || [];
    const maxRev = Math.max(1, ...cats.map(c => c.revenue || 0));
    document.getElementById('ldg-cats').innerHTML = cats.map(c => {
      const pct = Math.max(6, Math.round(((c.revenue || 0) / maxRev) * 100));
      return `<div>
        <div style="display:flex;justify-content:space-between;font-size:12.5px;margin-bottom:3px;">
          <span><b>${c.category}</b> (${c.count} records)</span>
          <span><b>${formatINR(c.revenue)}</b></span>
        </div>
        <div style="height:8px;background:#e2e8f0;border-radius:99px;overflow:hidden;">
          <div style="width:${pct}%;height:100%;background:#2563eb;"></div>
        </div>
      </div>`;
    }).join('') || '<div style="color:var(--muted);font-size:13px;">No ledger analytics yet.</div>';

    document.getElementById('ldg-body').innerHTML = (d.entries || []).map(e =>
      `<tr>
        <td><b>${e.id}</b></td>
        <td>${e.order_id}</td>
        <td>${e.customer_name}</td>
        <td><span class="cat-tag">${e.category}</span></td>
        <td><b>${formatINR(e.amount)}</b></td>
      </tr>`
    ).join('');
  } catch (err) {
    document.getElementById('ldg-run-msg').textContent = 'Error loading ledger: ' + err.message;
  }
}

async function startLedgerBatch() {
  const mode = document.getElementById('ldg-mode').value;
  const rec = document.getElementById('ldg-rec').value;
  const wrk = document.getElementById('ldg-wrk').value;
  const res = await fetch(`/api/ledger/jobs/start?mode=${encodeURIComponent(mode)}&workers=${encodeURIComponent(wrk)}&records=${encodeURIComponent(rec)}`, { method: 'POST' });
  const data = await res.json();
  document.getElementById('ldg-run-msg').textContent = `Started ${mode.toUpperCase()} batch (${Number(rec).toLocaleString('en-IN')} records, ${data.worker_processes || wrk} workers). Switch to Ops Dashboard to watch IARM detect & mitigate!`;
  loadLedger();
}

async function stopLedgerBatch() {
  await fetch('/api/ledger/jobs/stop', { method: 'POST' });
  document.getElementById('ldg-run-msg').textContent = 'Batch job stopped (IDLE).';
  loadLedger();
}

searchProducts();
if (window.location.pathname === '/ledger' || window.location.hash === '#ledger') {
  showTab('ledger');
}
setInterval(() => {
  if (!document.getElementById('tab-ledger').classList.contains('hidden')) loadLedger();
}, 2500);
</script>
</body>
</html>"""


@app.get("/ledger", response_class=HTMLResponse)
def ledger_portal():
    return storefront()
