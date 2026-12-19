"""
Continuous Concurrent User Traffic Generator for ShopPulse E-Commerce (IARM Victim).
Simulates realistic concurrent shoppers (Browse Catalog, Check Orders, Place Checkout Orders)
and computes real-time application-layer SLIs: RPS, P50/P95 latency, and Error Rate.
"""

from collections import deque
import json
import random
import threading
import time
import urllib.request


class ContinuousTrafficGenerator:
    """Drives steady concurrent HTTP user traffic against the E-Commerce Victim."""

    def __init__(
        self,
        base_url="http://localhost:8000",
        workers=4,
        think_time_sec=0.35,
    ):
        self.base_url = base_url.rstrip("/")
        self.workers = workers
        self.think_time_sec = think_time_sec

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.threads = []
        self.running = False

        self.window_samples = deque(maxlen=1000)
        self.total_requests = 0
        self.total_orders = 0
        self.total_errors = 0
        self.endpoint_counts = {"browse": 0, "orders": 0, "checkout": 0}

    def start(self):
        with self.lock:
            if self.running:
                return
            self.stop_event.clear()
            self.running = True
            self.threads = []
            for idx in range(self.workers):
                t = threading.Thread(
                    target=self._worker_loop,
                    name=f"shoppulse-user-{idx + 1}",
                    daemon=True,
                )
                t.start()
                self.threads.append(t)

    def stop(self):
        self.stop_event.set()
        with self.lock:
            self.running = False

    def set_workers(self, workers: int):
        count = max(0, min(int(workers), 30))
        with self.lock:
            if self.running and self.workers == count and count > 0:
                return
        self.stop()
        with self.lock:
            self.workers = count
        if count > 0:
            self.start()

    def _send_one_request(self):
        roll = random.random()
        start = time.perf_counter()
        error = False

        try:
            if roll < 0.82:
                kind = "browse"
                cat = random.choice(["", "Electronics", "Fashion", "Home"])
                url = f"{self.base_url}/api/products?limit=25&category={cat}"
                req = urllib.request.Request(url, method="GET")
            elif roll < 0.95:
                kind = "orders"
                url = f"{self.base_url}/api/orders?limit=20"
                req = urllib.request.Request(url, method="GET")
            else:
                kind = "checkout"
                url = f"{self.base_url}/api/orders"
                body = json.dumps({
                    "product_id": random.randint(1, 50),
                    "quantity": random.randint(1, 3),
                    "customer_name": f"Customer-{random.randint(100, 999)}",
                    "delivery_address": random.choice(["Indiranagar, Bengaluru", "Bandra, Mumbai", "Koramangala, Bengaluru", "Hitech City, Hyderabad"]),
                    "payment_method": random.choice(["UPI", "Card", "NetBanking"]),
                }).encode("utf-8")
                req = urllib.request.Request(
                    url,
                    data=body,
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )

            with urllib.request.urlopen(req, timeout=5) as resp:
                resp.read()
        except Exception:
            error = True
            kind = "browse"

        latency_ms = (time.perf_counter() - start) * 1000.0
        now = time.time()

        with self.lock:
            self.total_requests += 1
            if kind == "checkout" and not error:
                self.total_orders += 1
            if error:
                self.total_errors += 1
            self.endpoint_counts[kind] += 1
            self.window_samples.append((now, latency_ms, error, kind))

    def _worker_loop(self):
        while not self.stop_event.is_set():
            self._send_one_request()
            if self.think_time_sec > 0:
                self.stop_event.wait(self.think_time_sec)

    def snapshot(self, lookback_sec=10.0):
        now = time.time()
        with self.lock:
            recent = [s for s in self.window_samples if now - s[0] <= lookback_sec]
            total_req = self.total_requests
            total_ord = self.total_orders
            total_err = self.total_errors
            mix = dict(self.endpoint_counts)
            is_running = self.running

        latencies = sorted(s[1] for s in recent)
        browse_lats = sorted(s[1] for s in recent if s[3] == "browse" and not s[2])
        recent_errors = sum(1 for s in recent if s[2])

        rps = round(len(recent) / lookback_sec, 1)
        p50 = round(latencies[len(latencies) // 2], 2) if latencies else 0.0
        p95 = (
            round(latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))], 2)
            if latencies
            else 0.0
        )
        browse_p95 = (
            round(browse_lats[min(len(browse_lats) - 1, int(0.95 * len(browse_lats)))], 2)
            if browse_lats
            else p95
        )
        err_pct = round((recent_errors / len(recent)) * 100.0, 2) if recent else 0.0

        return {
            "running": is_running,
            "workers": self.workers,
            "rps": rps,
            "p50_latency_ms": p50,
            "p95_latency_ms": p95,
            "browse_p95_ms": browse_p95,
            "error_rate_percent": err_pct,
            "total_requests": total_req,
            "total_orders": total_ord,
            "total_errors": total_err,
            "endpoint_mix": mix,
        }


if __name__ == "__main__":
    gen = ContinuousTrafficGenerator()
    print("Starting ShopPulse continuous user traffic generator (Ctrl+C to stop)...")
    gen.start()
    try:
        while True:
            time.sleep(2)
            print(gen.snapshot())
    except KeyboardInterrupt:
        gen.stop()
