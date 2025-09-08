#!/usr/bin/env python3
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from configs import kafka_config


def choose_sensor_name() -> str:
    return random.choice(["temperature", "humidity"])


def generate_sensor_id(bits: int = 32) -> int:
    return random.getrandbits(bits)


def generate_value(sensor_name: str) -> float:
    if sensor_name == "temperature":
        return round(random.uniform(25.0, 45.0), 1)
    elif sensor_name == "humidity":
        return round(random.uniform(15.0, 85.0), 1)
    else:
        # Fallback (shouldn't happen)
        return 0.0


def main():
    topic = "goit_yl_building_sensors"

    sensor_name = choose_sensor_name()
    sensor_id = generate_sensor_id()

    print(
        f"[producer] Using sensor_name='{sensor_name}', sensor_id='{sensor_id}', topic='{topic}', brokers='{kafka_config['bootstrap_servers']}'")

    producer = KafkaProducer(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        acks="all",
        batch_size=0,
        linger_ms=50,
        retries=5,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    shutting_down = {"flag": False}

    def handle_shutdown(signum, frame):
        if not shutting_down["flag"]:
            print("\n[producer] Shutdown signal received, flushing and closing...")
            shutting_down["flag"] = True

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    try:
        while not shutting_down["flag"]:
            value = generate_value(sensor_name)
            message = {
                "sensor_id": sensor_id,
                "sensor_name": sensor_name,
                "value": value,
                "ts": datetime.now(timezone.utc).isoformat(),
            }
            # Use sensor_id as key so records are partitioned consistently per sensor
            future = producer.send(topic, key=str(sensor_id), value=message)

            try:
                metadata = future.get(timeout=10)
                print(
                    f"[producer] Sent to {metadata.topic} [partition {metadata.partition}] at offset {metadata.offset}: {message}")
            except Exception as e:
                print(f"[producer] Error sending message: {e}", file=sys.stderr)

            time.sleep(1.0)
    finally:
        try:
            producer.flush(timeout=10)
        finally:
            producer.close()
        print("[producer] Closed.")


if __name__ == "__main__":
    main()
