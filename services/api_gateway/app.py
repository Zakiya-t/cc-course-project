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
    description="Routes traffic across independent products, orders, and payment microservices.",
    version="2.0.0",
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
    customer_name: str = "online-shopper"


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
def api_products(q: str = "", category: str = "", limit: int = 25):
    start = perf_counter()
    params = urllib.parse.urlencode({"q": q, "category": category, "limit": limit})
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
def api_start_ledger_job(mode: str = "cpu", workers: int = 8):
    params = urllib.parse.urlencode({"mode": mode, "workers": workers})
    return _forward_json(f"{LEDGER_URL}/jobs/start?{params}", method="POST")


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
<html><head><title>ShopPulse Microservices Storefront</title>
<style>
  body { font-family: system-ui, sans-serif; background: #0b1020; color: #e2e8f0; margin: 22px; }
  h1 { color: #38bdf8; } .sub { color: #94a3b8; margin-bottom: 16px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; margin-bottom: 16px; }
  .card { background: #131b31; border: 1px solid #27355d; padding: 14px; border-radius: 10px; }
  button { background: #2563eb; color: #fff; border: none; padding: 8px 14px; border-radius: 7px; cursor: pointer; font-weight: 600; margin-right: 8px; }
  table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 13px; }
  th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid #27355d; }
</style></head>
<body>
  <h1>ShopPulse Microservices Storefront</h1>
  <div class="sub">api-gateway (:8000) &rarr; products-service (products-db) + orders-service (orders-db) + payment-service (payments-db)</div>
  <div class="grid" id="stats"></div>
  <div class="card">
    <button onclick="loadProducts()">Browse Catalog (products-service)</button>
    <button onclick="placeOrder()">Checkout Order (orders + products + payment)</button>
    <span id="order-msg" style="color:#4ade80;font-weight:600;"></span>
    <table><thead><tr><th>SKU</th><th>Product</th><th>Category</th><th>Price</th><th>Stock</th></tr></thead>
    <tbody id="prods"></tbody></table>
  </div>
  <div class="card" style="margin-top:14px;">
    <strong>Recent Confirmed Orders &amp; Payments</strong>
    <table><thead><tr><th>Order ID</th><th>Product</th><th>Amount</th><th>Payment ID</th><th>Status</th></tr></thead>
    <tbody id="ords"></tbody></table>
  </div>
<script>
async function refresh() {
  const s = await (await fetch('/api/summary')).json();
  document.getElementById('stats').innerHTML = `
    <div class="card"><b>Live RPS</b><br><span style="font-size:20px;color:#38bdf8">${s.rps} req/s</span></div>
    <div class="card"><b>P50 / P95 Latency</b><br><span style="font-size:20px;color:#4ade80">${s.p50_latency_ms} / ${s.p95_latency_ms} ms</span></div>
    <div class="card"><b>Total Requests</b><br><span style="font-size:20px">${s.total_requests}</span></div>
    <div class="card"><b>Total Orders</b><br><span style="font-size:20px">${s.total_orders}</span></div>`;
  const o = await (await fetch('/api/orders?limit=6')).json();
  document.getElementById('ords').innerHTML = (o.orders || []).map(x =>
    `<tr><td>${x.id}</td><td>${x.product_name}</td><td>$${x.total_amount}</td><td>${x.payment_id}</td><td>${x.status}</td></tr>`).join('');
}
async function loadProducts() {
  const d = await (await fetch('/api/products?limit=8')).json();
  document.getElementById('prods').innerHTML = d.items.map(p =>
    `<tr><td>${p.sku}</td><td>${p.name}</td><td>${p.category}</td><td>$${p.price}</td><td>${p.stock}</td></tr>`).join('');
}
async function placeOrder() {
  const d = await (await fetch('/api/orders', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({product_id:1, quantity:1, customer_name:'demo-user'})})).json();
  document.getElementById('order-msg').textContent = `Confirmed ${d.order_id} | Pay ${d.payment_id} in ${(d.processing_time_seconds*1000).toFixed(1)} ms`;
  refresh(); loadProducts();
}
loadProducts(); refresh(); setInterval(refresh, 2000);
</script></body></html>"""
