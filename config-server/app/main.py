from flask import Flask, request, jsonify

app = Flask(__name__)
registry = {}


@app.post("/register")
def register():
    data = request.get_json(force=True)
    service_name = data.get("service_name")
    service_url = data.get("service_url")

    if not service_name or not service_url:
        return jsonify({"error": "service_name and service_url are required"}), 400

    if service_name not in registry:
        registry[service_name] = set()
    registry[service_name].add(service_url)
    print(f"Registered {service_name} at {service_url}", flush=True)
    return jsonify({"ok": True})


@app.get("/locations")
def get_locations():
    service_name = request.args.get("service")
    if service_name:
        return jsonify({service_name: list(registry.get(service_name, []))})
    return jsonify({k: list(v) for k, v in registry.items()})
