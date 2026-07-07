import requests
import random
import time
import websocket
import json

URL = "ws://localhost:8085/ws"

devices = [f"device-{i}" for i in range(1, 6)]

TYPES = ["system", "network", "iot"]

REGIONS = ["us-east", "us-west", "eu", "asia"]

INTERFACES = ["eth0", "eth1", "wlan0"]


def generate_metrics(metric_type):
    metrics = {}

    if metric_type == "system":
        metrics["cpu"] = random.uniform(10, 90)
        metrics["memory"] = random.uniform(20, 95)

    elif metric_type == "network":
        metrics["latency_ms"] = random.uniform(1, 100)
        metrics["throughput"] = random.uniform(100, 10000)

    elif metric_type == "iot":
        metrics["temperature"] = random.uniform(20, 80)
        metrics["battery"] = random.uniform(0, 100)


    if random.random() < 0.05:
        metrics["cpu"] = random.uniform(95, 100)

    return metrics


def generate_metadata(metric_type):
    metadata = {
        "region": random.choice(REGIONS),
        "device_type": metric_type
    }

    if metric_type == "network":
        metadata["interface"] = random.choice(INTERFACES)

    return metadata




def generate_metrics(metric_type):
    metrics = {}

    if metric_type == "system":
        metrics["cpu"] = random.uniform(10, 90)
        metrics["memory"] = random.uniform(20, 95)

    elif metric_type == "network":
        metrics["latency_ms"] = random.uniform(1, 100)
        metrics["throughput"] = random.uniform(100, 10000)

    elif metric_type == "iot":
        metrics["temperature"] = random.uniform(20, 80)
        metrics["battery"] = random.uniform(0, 100)

    return metrics


def generate_metadata(metric_type):
    return {
        "region": random.choice(["us", "eu", "asia"]),
        "device_type": metric_type
    }


ws = websocket.WebSocket()
ws.connect(URL)

while True:
    metric_type = random.choice(TYPES)

    data = {
        "version": "v1",
        "device_id": random.choice(devices),
        "timestamp": int(time.time()),
        "type": metric_type,
        "metrics": generate_metrics(metric_type),
        "metadata": generate_metadata(metric_type)
    }

    ws.send(json.dumps(data))
    print("sent:", data)

    time.sleep(0.2)