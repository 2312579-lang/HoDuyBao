from flask import Flask, jsonify, render_template, request
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt
import threading
import json
import time
from collections import deque
import uuid
import logging
from logging.handlers import RotatingFileHandler
import os

MQTT_BROKER = "test.mosquitto.org"
MQTT_PORT = 1883

app = Flask(__name__)
app.config["SECRET_KEY"] = "iot_env"
socketio = SocketIO(app, cors_allowed_origins="*")

# Node lưu trong RAM
nodes = {}

# Cache dữ liệu sensor để chart sử dụng
sensor_data = {}  # {node_id: {"temp":[], "humi":[], "time":[]}}

# Logger cho dữ liệu
data_logger = logging.getLogger("sensor_data")
data_logger.setLevel(logging.INFO)
handler = RotatingFileHandler("sensor_data.log", maxBytes=1048576, backupCount=5)
handler.setFormatter(logging.Formatter("%(message)s"))
data_logger.addHandler(handler)

# ===========================================
# MQTT SUBSCRIBER — NHẬN DATA TỪ PUBLISHER
# ===========================================

def on_connect(client, userdata, flags, rc):
    print("[Subscriber] Connected:", rc)
    client.subscribe("iotdemo/nodes/+/data")

def on_message(client, userdata, msg):
    node_id = msg.topic.split("/")[2]
    payload = json.loads(msg.payload.decode())

    # Log data vào file
    data_logger.info(json.dumps({
        "node_id": node_id,
        "timestamp": payload["timestamp"],
        "temp": payload["temp"],
        "humi": payload["humi"]
    }))

    # Lưu cache để chart đọc
    if node_id not in sensor_data:
        sensor_data[node_id] = {
            "temp": deque(maxlen=50),
            "humi": deque(maxlen=50),
            "time": deque(maxlen=50)
        }

    sensor_data[node_id]["temp"].append(payload["temp"])
    sensor_data[node_id]["humi"].append(payload["humi"])
    sensor_data[node_id]["time"].append(payload["timestamp"])

    # Emit realtime
    socketio.emit("mqtt_data", {"node": node_id, "data": payload})


# MQTT thread
def mqtt_sub_thread():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_forever()

threading.Thread(target=mqtt_sub_thread, daemon=True).start()


# ===========================================
# REST API
# ===========================================

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/nodes", methods=["GET"])
def get_nodes():
    return jsonify(nodes)


@app.route("/api/nodes", methods=["POST"])
def create_node():
    node_id = str(uuid.uuid4())[:8]
    nodes[node_id] = {
        "id": node_id,
        "x": 200,
        "y": 200,
        "status": "off"
    }
    return jsonify(nodes[node_id])


@app.route("/api/nodes/<node_id>/toggle", methods=["POST"])
def toggle_node(node_id):
    if node_id not in nodes:
        return jsonify({"error": "Node not found"}), 404

    current = nodes[node_id]["status"]
    new_status = "off" if current == "on" else "on"
    nodes[node_id]["status"] = new_status

    # Gửi lệnh MQTT cho publisher
    c = mqtt.Client()
    c.connect(MQTT_BROKER, MQTT_PORT, 60)
    c.publish(f"iotdemo/nodes/{node_id}/control", new_status)
    c.disconnect()

    socketio.emit("node_status_changed", {"id": node_id, "status": new_status})

    return jsonify(nodes[node_id])


@app.route("/api/nodes/<node_id>", methods=["DELETE"])
def delete_node(node_id):
    if node_id not in nodes:
        return jsonify({"error": "Node not found"}), 404

    # Gửi lệnh delete cho publisher
    c = mqtt.Client()
    c.connect(MQTT_BROKER, MQTT_PORT, 60)
    c.publish(f"iotdemo/nodes/{node_id}/control", "delete")
    c.disconnect()

    nodes.pop(node_id)
    sensor_data.pop(node_id, None)

    return jsonify({"success": True})


@app.route("/api/nodes/<node_id>/position", methods=["POST"])
def update_position(node_id):
    if node_id not in nodes:
        return jsonify({"error": "Node not found"}), 404

    data = request.get_json()
    nodes[node_id]["x"] = data["x"]
    nodes[node_id]["y"] = data["y"]
    return jsonify(nodes[node_id])


@app.route("/api/log_mqtt_data", methods=["POST"])
def log_mqtt_data():
    print("Frontend MQTT data:", request.json)
    return {"status": "ok"}


# ===========================================
# Chart pages
# ===========================================

@app.route("/chart/<node_id>")
def chart_page(node_id):
    if node_id not in nodes:
        return "Node not found", 404
    return render_template("chart.html", node_id=node_id)


@app.route("/chart/global")
def global_chart_page():
    return render_template("global_chart.html")


# ===========================================
if __name__ == "__main__":
    os.makedirs("templates", exist_ok=True)
    os.makedirs("static", exist_ok=True)

    print("Server running at http://localhost:5000")
    socketio.run(app, host="0.0.0.0", port=5000, debug=True)
