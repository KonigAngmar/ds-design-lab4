import requests

url = "http://localhost:8000/transaction"

for i in range(1, 11):
    payload = {
        "user_id": "test_user_1",
        "amount": 10,
        "msg": f"msg{i}"
    }
    
    try:
        response = requests.post(url, json=payload, timeout=5)
        print(f"POST {payload['msg']} -> Status: {response.status_code}, Response: {response.text.strip()}")
    except Exception as e:
        print(f"POST {payload['msg']} -> Error: {e}")
