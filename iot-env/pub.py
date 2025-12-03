import time
import json
import random
import numpy as np
import paho.mqtt.client as mqtt

MQTT_BROKER = "test.mosquitto.org"
MQTT_PORT = 1883

# Lưu trạng thái node mà publisher quản lý
nodes_status = {}  # {node_id: "on"/"off"}

client = mqtt.Client()

# Khi publisher kết nối
def on_connect(client, userdata, flags, rc):
    print("Publisher connected:", rc)
    client.subscribe("iotdemo/nodes/+/control")  # Lắng nghe lệnh ON/OFF/DELETE


# Khi nhận lệnh điều khiển từ Flask server
def on_message(client, userdata, msg):
    node_id = msg.topic.split("/")[2]
    command = msg.payload.decode().strip()

    print(f"[CONTROL] Node {node_id} → {command}")

    # Xóa node
    if command == "delete":
        if node_id in nodes_status:
            nodes_status.pop(node_id)
            print(f"Node {node_id} deleted → stop publishing")
        return

    # ON / OFF node
    if command in ["on", "off"]:
        nodes_status[node_id] = command
        print(f"[STATE] Node {node_id} set to {command}")


# Vòng lặp xuất dữ liệu sensor
def simulate_loop():
    while True:
        for node_id, status in nodes_status.items():
            if status == "on":
                ts = time.time()
                temp = 20 + 5 * np.sin(ts / 10) + random.uniform(-1, 1)
                humi = 50 + 15 * np.cos(ts / 12) + random.uniform(-2, 2)

                payload = json.dumps({
                    "temp": round(temp, 2),
                    "humi": round(humi, 2),
                    "timestamp": ts
                })

                topic = f"iotdemo/nodes/{node_id}/data"
                print(f"PUB → {topic}: {payload}")
                client.publish(topic, payload)

        time.sleep(2)


# Setup MQTT
client.on_connect = on_connect
client.on_message = on_message

client.connect(MQTT_BROKER, MQTT_PORT, 60)
client.loop_start()

print("Publisher READY. Waiting for ON/OFF/DELETE commands...")
simulate_loop()
