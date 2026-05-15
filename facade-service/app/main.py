from flask import Flask, request, jsonify
import os, time, uuid, threading, json
import requests
from concurrent.futures import ThreadPoolExecutor
import hazelcast
import random

app = Flask(__name__)

CONFIG_SERVER_URL = os.getenv("CONFIG_SERVER_URL", "http://config-server:8000")
HAZELCAST_URLS = os.getenv("HAZELCAST_URLS", "127.0.0.1:5701").split(",")

client = hazelcast.HazelcastClient(cluster_name="dev", cluster_members=HAZELCAST_URLS)
counter_queue = client.get_queue("counter_queue").blocking()

_metrics_lock = threading.Lock()
metrics = {
    "post": {"count": 0, "logging_total_ms": 0.0, "counter_total_ms": 0.0},
    "get_user": {"count": 0, "logging_total_ms": 0.0, "counter_total_ms": 0.0},
    "get_accounts": {"count": 0, "counter_total_ms": 0.0},
}

def _ms(dt_ns: int) -> float:
    return dt_ns / 1_000_000.0

session = requests.Session()
executor = ThreadPoolExecutor(max_workers=32)

class FailedResponse:
    def __init__(self, text: str, default_json: dict = None):
        self.status_code = 502
        self.text = text
        self._default_json = default_json or {}
    def json(self):
        return self._default_json

def get_service_urls(service_name):
    try:
        resp = session.get(f"{CONFIG_SERVER_URL}/locations?service={service_name}", timeout=2)
        urls = resp.json().get(service_name, [])
        return urls
    except Exception as e:
        print(f"[FACADE] Failed to get locations for {service_name}: {e}", flush=True)
        return []

def _timed_logging(method: str, path: str, **kwargs):
    urls = get_service_urls("logging-service")
    if not urls:
        return FailedResponse("No logging-service instances available", {}), 0
        
    random.shuffle(urls)
    t0 = time.perf_counter_ns()
    last_error = None
    for url in urls:
        try:
            resp = session.request(method, url + path, timeout=2, **kwargs)
            dt = time.perf_counter_ns() - t0
            return resp, dt
        except requests.exceptions.RequestException as e:
            last_error = e

    dt = time.perf_counter_ns() - t0
    return FailedResponse(str(last_error), {}), dt

def _timed_counter(method: str, path: str, **kwargs):
    urls = get_service_urls("counter-service")
    if not urls:
        return FailedResponse("No counter-service instances available", {"balance": None}), 0
        
    url = random.choice(urls)
    t0 = time.perf_counter_ns()
    try:
        resp = session.request(method, url + path, timeout=2, **kwargs)
    except requests.exceptions.RequestException as e:
        resp = FailedResponse(str(e), {"balance": None})
    dt = time.perf_counter_ns() - t0
    return resp, dt

@app.post("/transaction")
def create_transaction():
    data = request.get_json(force=True)
    user_id = str(data["user_id"])
    amount = int(data.get("amount", 0))
    msg = str(data.get("msg", ""))

    transaction_id = str(uuid.uuid4())
    timestamp = time.time_ns()
    full_tx = {
        "transaction_id": transaction_id,
        "user_id": user_id,
        "amount": amount,
        "timestamp": timestamp,
        "msg": msg,
    }

    f_log = executor.submit(_timed_logging, "POST", "/transaction", json=full_tx)
    
    t0_cnt = time.perf_counter_ns()
    try:
        counter_queue.put(json.dumps(full_tx))
        cnt_dt = time.perf_counter_ns() - t0_cnt
        cnt_success = True
    except Exception as e:
        cnt_dt = time.perf_counter_ns() - t0_cnt
        cnt_success = False
        print(f"[FACADE] Failed to put to queue: {e}")

    (log_resp, log_dt) = f_log.result()

    if log_resp.status_code >= 400:
        return jsonify({"error": "logging-service error", "details": log_resp.text}), 502
    if not cnt_success:
        return jsonify({"error": "counter-service queue error"}), 502

    with _metrics_lock:
        metrics["post"]["count"] += 1
        metrics["post"]["logging_total_ms"] += _ms(log_dt)
        metrics["post"]["counter_total_ms"] += _ms(cnt_dt)

    return jsonify({"transaction_id": transaction_id, "balance": "pending"})

@app.get("/user/<user_id>")
def get_user(user_id: str):
    f_log = executor.submit(_timed_logging, "GET", f"/transactions/{user_id}")
    f_cnt = executor.submit(_timed_counter, "GET", f"/balance/{user_id}")

    (log_resp, log_dt) = f_log.result()
    (cnt_resp, cnt_dt) = f_cnt.result()

    if log_resp.status_code >= 400:
        return jsonify({"error": "logging-service error", "details": log_resp.text}), 502
    
    with _metrics_lock:
        metrics["get_user"]["count"] += 1
        metrics["get_user"]["logging_total_ms"] += _ms(log_dt)
        metrics["get_user"]["counter_total_ms"] += _ms(cnt_dt)

    bal = None
    if cnt_resp.status_code < 400:
        bal = cnt_resp.json().get("balance")
        
    return jsonify({
        "balance": bal,
        "transactions": log_resp.json().get("transactions", []),
    })

@app.get("/accounts")
def get_accounts():
    resp, dt = _timed_counter("GET", "/balances")
    if resp.status_code >= 400:
        return jsonify({"error": "counter-service error", "details": resp.text}), 502

    with _metrics_lock:
        metrics["get_accounts"]["count"] += 1
        metrics["get_accounts"]["counter_total_ms"] += _ms(dt)

    return jsonify(resp.json())

@app.get("/metrics")
def get_metrics():
    with _metrics_lock:
        out = {"ts": time.time(), "metrics": {k: v.copy() for k, v in metrics.items()}}
    for k, v in out["metrics"].items():
        c = v.get("count", 0) or 0
        if c > 0:
            if "logging_total_ms" in v:
                v["logging_avg_ms"] = v["logging_total_ms"] / c
            if "counter_total_ms" in v:
                v["counter_avg_ms"] = v["counter_total_ms"] / c
    return jsonify(out)

@app.post("/metrics/reset")
def reset_metrics():
    with _metrics_lock:
        metrics["post"] = {"count": 0, "logging_total_ms": 0.0, "counter_total_ms": 0.0}
        metrics["get_user"] = {"count": 0, "logging_total_ms": 0.0, "counter_total_ms": 0.0}
        metrics["get_accounts"] = {"count": 0, "counter_total_ms": 0.0}
    try:
        _timed_logging("POST", "/reset")
        _timed_counter("POST", "/reset")
    except Exception as e:
        print(f"Error resetting services: {e}")
    return jsonify({"ok": True})
