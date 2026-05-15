from flask import Flask, request, jsonify
import psycopg2
import os
import json
import requests
import threading
import time
import hazelcast

app = Flask(__name__)

DB_HOST = os.environ.get("DB_HOST", "db")
DB_USER = os.environ.get("DB_USER", "postgres")
DB_PASS = os.environ.get("DB_PASS", "postgres")
DB_NAME = os.environ.get("DB_NAME", "counter_db")
HAZELCAST_URLS = os.environ.get("HAZELCAST_URLS", "127.0.0.1:5701").split(",")

client = hazelcast.HazelcastClient(cluster_name="dev", cluster_members=HAZELCAST_URLS)
queue = client.get_queue("counter_queue").blocking()

def get_db_connection():
    return psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME)

def init_db():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS balances (
            user_id VARCHAR(255) PRIMARY KEY,
            balance BIGINT NOT NULL
        )
        """
    )
    conn.commit()
    cur.close()
    conn.close()

try:
    init_db()
except Exception as e:
    print(f"Initial DB connection failed, will retry: {e}", flush=True)

def apply_transaction_internal(user_id, amount):
    conn = get_db_connection()
    cur = conn.cursor()
    
    cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
    row = cur.fetchone()
    if row is None:
        cur_balance = amount
        cur.execute(
            "INSERT INTO balances (user_id, balance) VALUES (%s, %s)",
            (user_id, cur_balance),
        )
    else:
        cur_balance = row[0] + amount
        cur.execute(
            "UPDATE balances SET balance = %s WHERE user_id = %s",
            (cur_balance, user_id),
        )
    conn.commit()
    cur.close()
    conn.close()
    print(f"[COUNTER] User {user_id} balance: {cur_balance} ({amount:+d})", flush=True)

def process_queue():
    while True:
        try:
            msg = queue.take() # blocks until message is available
            tx = json.loads(msg)
            apply_transaction_internal(str(tx["user_id"]), int(tx.get("amount", 0)))
        except Exception as e:
            print(f"Error processing queue message: {e}", flush=True)
            time.sleep(1)

threading.Thread(target=process_queue, daemon=True).start()

def register_to_config_server():
    CONFIG_SERVER_URL = os.environ.get("CONFIG_SERVER_URL")
    SERVICE_URL = os.environ.get("SERVICE_URL")
    if CONFIG_SERVER_URL and SERVICE_URL:
        def do_register():
            while True:
                try:
                    requests.post(f"{CONFIG_SERVER_URL}/register", json={"service_name": "counter-service", "service_url": SERVICE_URL}, timeout=5)
                    break
                except Exception as e:
                    print(f"Failed to register, retrying... {e}", flush=True)
                    time.sleep(2)
        threading.Thread(target=do_register, daemon=True).start()

register_to_config_server()

@app.get("/balance/<user_id>")
def get_balance(user_id: str):
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
        row = cur.fetchone()
        cur.close()
        conn.close()
        balance = row[0] if row else 0
        return jsonify({"balance": balance})
    except Exception as e:
        return jsonify({"balance": 0, "error": str(e)}), 500

@app.get("/balances")
def get_all_balances():
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("SELECT user_id, balance FROM balances")
        rows = cur.fetchall()
        cur.close()
        conn.close()
        balances = {row[0]: row[1] for row in rows}
        return jsonify({"balances": balances})
    except Exception as e:
        return jsonify({"balances": {}, "error": str(e)}), 500

@app.post("/reset")
def reset_data():
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("DELETE FROM balances")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        pass
    return jsonify({"ok": True})
