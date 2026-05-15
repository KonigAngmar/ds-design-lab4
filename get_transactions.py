import requests
import json

url = "http://localhost:8000/user/test_user_1"

try:
    response = requests.get(url, timeout=5)
    data = response.json()
    
    print("--- GET RESPONSE ---")
    print(f"Status Code: {response.status_code}")
    print(json.dumps(data, indent=4))
    
except Exception as e:
    print(f"Error executing GET request: {e}")
