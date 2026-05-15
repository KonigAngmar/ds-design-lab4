import requests
import json
import time

BASE_URL = "http://localhost:8000"

def reset_metrics():
    requests.post(f"{BASE_URL}/metrics/reset")

def get_metrics():
    r = requests.get(f"{BASE_URL}/metrics")
    return r.json()["metrics"]["post"]

def run_test(num_accounts, num_requests_per_account=1):
    total_start = time.time()
    for i in range(num_accounts):
        user_id = f"test_user_{i}"
        for j in range(num_requests_per_account):
            payload = {"user_id": user_id, "amount": 10, "msg": f"msg_{j}"}
            requests.post(f"{BASE_URL}/transaction", json=payload)
    total_end = time.time()
    return (total_end - total_start) * 1000

print("Running 1 account scenario...")
reset_metrics()
total_time_1 = run_test(1, 1)
metrics_1 = get_metrics()

print("Running 10 accounts scenario...")
reset_metrics()
total_time_10 = run_test(10, 1)
metrics_10 = get_metrics()

print("\n--- RESULTS ---")
print(f"1 Account: Total={total_time_1:.2f}ms, Log={metrics_1['logging_avg_ms']:.2f}ms, Cnt={metrics_1['counter_avg_ms']:.2f}ms")
print(f"10 Accounts: Total={total_time_10:.2f}ms, Log={metrics_10['logging_avg_ms']:.2f}ms, Cnt={metrics_10['counter_avg_ms']:.2f}ms")
