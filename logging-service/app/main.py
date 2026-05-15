from flask import Flask, request, jsonify
import hazelcast
import os
import json
import requests
import threading
import time
import consul
import socket

app = Flask(__name__)

CONSUL_HOST = os.getenv("CONSUL_HOST", "consul")
SERVICE_NAME = os.getenv("SERVICE_NAME", "logging-service")
SERVICE_PORT = 8000

c = consul.Consul(host=CONSUL_HOST)

def get_config_from_consul():
    while True:
        try:
            _, urls_data = c.kv.get('config/hazelcast/urls')
            _, cluster_data = c.kv.get('config/hazelcast/cluster')
            if urls_data and cluster_data:
                return urls_data['Value'].decode().split(','), cluster_data['Value'].decode()
        except Exception as e:
            print(f"[LOG] Waiting for Consul KV... {e}", flush=True)
        time.sleep(2)

HAZELCAST_URLS, CLUSTER_NAME = get_config_from_consul()
client = hazelcast.HazelcastClient(cluster_name=CLUSTER_NAME, cluster_members=HAZELCAST_URLS)

_by_id = client.get_map("transactions_by_id").blocking()
_by_user = client.get_map("transactions_by_user").blocking()

@app.post("/transaction")
def add_transaction():
    data = request.get_json(force=True)
    tx = {
        "transaction_id": str(data["transaction_id"]),
        "user_id": str(data["user_id"]),
        "amount": int(data.get("amount", 0)),
        "timestamp": int(data["timestamp"]),
        "msg": str(data.get("msg", "")),
    }

    tx_json = json.dumps(tx)
    _by_id.put(tx["transaction_id"], tx_json)

    user_txs_json = _by_user.get(tx["user_id"])
    if user_txs_json:
        user_txs = json.loads(user_txs_json)
    else:
        user_txs = []
    user_txs.append(tx)
    _by_user.put(tx["user_id"], json.dumps(user_txs))

    print(f"[LOG] Received transaction: {tx}", flush=True)
    return jsonify({"ok": True})

@app.get("/transactions/<user_id>")
def get_user_transactions(user_id: str):
    user_txs_json = _by_user.get(user_id)
    if user_txs_json:
        return jsonify({"transactions": json.loads(user_txs_json)})
    return jsonify({"transactions": []})

@app.get("/transactions")
def get_all_transactions():
    keys = _by_id.key_set()
    txs = []
    for k in keys:
        txs.append(json.loads(_by_id.get(k)))
    return jsonify({"transactions": txs})

@app.post("/reset")
def reset_data():
    _by_id.clear()
    _by_user.clear()
    return jsonify({"ok": True})

@app.get("/health")
def health():
    return jsonify({"status": "UP"})

def register_service():
    hostname = socket.gethostname()
    ip_addr = socket.gethostbyname(hostname)
    service_id = f"{SERVICE_NAME}-{hostname}"
    
    c.agent.service.register(
        SERVICE_NAME,
        service_id=service_id,
        address=ip_addr,
        port=SERVICE_PORT,
        check=consul.Check.http(f"http://{ip_addr}:{SERVICE_PORT}/health", interval="10s")
    )
    print(f"[LOG] Registered as {service_id} at {ip_addr}:{SERVICE_PORT}", flush=True)

register_service()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=SERVICE_PORT)
