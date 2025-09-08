#!/usr/bin/env python3
import json
import signal
import sys
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

from configs import kafka_config

SENSORS_TOPIC = "goit_yl_building_sensors"
TEMP_ALERTS_TOPIC = "goit_yl_temperature_alerts"
HUM_ALERTS_TOPIC = "goit_yl_humidity_alerts"

ALLOWED_RANGES = {
    "temperature": (25.0, 40.0),  # inclusive
    "humidity": (20.0, 80.0),  # inclusive
}

ALERTS_TOPICS = {
    "temperature": TEMP_ALERTS_TOPIC,
    "humidity": HUM_ALERTS_TOPIC,
}


def in_allowed_range(sensor_name: str, value: float) -> bool:
    bounds = ALLOWED_RANGES.get(sensor_name)

    if not bounds:
        return True  # If unknown sensor type, treat as allowed to avoid false alerts

    low, high = bounds

    return low <= value <= high


def build_alert(sensor_id: int | str, sensor_name: str, value: float) -> dict:
    low, high = ALLOWED_RANGES.get(sensor_name)

    return {
        "sensor_id": sensor_id,
        "sensor_name": sensor_name,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "value": value,
        "message": f"Out-of-range {sensor_name} reading: {value} (allowed {low}–{high})",
    }


def main():
    group_id = "sensor-monitor"

    print(
        f"[consumer] Starting. Brokers='{kafka_config['bootstrap_servers']}', group_id='{group_id}', topic='{SENSORS_TOPIC}'")

    consumer = KafkaConsumer(
        SENSORS_TOPIC,
        bootstrap_servers=kafka_config["bootstrap_servers"],
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: json.loads(b.decode("utf-8")) if b is not None else None,
        consumer_timeout_ms=0,  # block indefinitely
    )

    producer = KafkaProducer(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        acks="all",
        linger_ms=50,
        retries=5,
        batch_size=0,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    shutting_down = {"flag": False}

    def handle_shutdown(signum, frame):
        if not shutting_down["flag"]:
            print("\n[consumer] Shutdown signal received, closing...")
            shutting_down["flag"] = True

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    try:
        while not shutting_down["flag"]:
            records = consumer.poll(timeout_ms=1000, max_records=100)
            if not records:
                continue

            for tp, msgs in records.items():
                for msg in msgs:
                    try:
                        payload = msg.value or {}
                        sensor_id = payload.get("sensor_id")
                        sensor_name = payload.get("sensor_name")
                        value = payload.get("value")

                        if sensor_name not in ALLOWED_RANGES:
                            # Unknown sensor type; skip but commit offset to move on
                            print(f"[consumer] Skipping unknown sensor type: {sensor_name} payload={payload}")
                            continue

                        if value is None:
                            print(f"[consumer] Missing 'value' in message: {payload}", file=sys.stderr)
                            continue

                        if in_allowed_range(sensor_name, float(value)):
                            # In range; nothing to do
                            continue

                        # Out of range: log and publish alert
                        print(
                            f"[consumer] ALERT: sensor_id={sensor_id} sensor_name={sensor_name} value={value} payload={payload}")

                        alert = build_alert(sensor_id, sensor_name, float(value))
                        alert_topic = ALERTS_TOPICS.get(sensor_name)

                        # Use sensor_id as key for partitioning consistency
                        future = producer.send(alert_topic, key=str(sensor_id), value=alert)
                        # Optionally wait to surface errors
                        future.get(timeout=10)

                    except Exception as e:
                        # Log and continue with next message in batch
                        print(
                            f"[consumer] Error processing message at {msg.topic}[{msg.partition}] offset {msg.offset}: {e}",
                            file=sys.stderr)

            # Commit offsets after processing the batch (at-least-once semantics)
            try:
                consumer.commit()
            except Exception as e:
                print(f"[consumer] Commit failed: {e}", file=sys.stderr)

    finally:
        try:
            producer.flush(timeout=10)
        finally:
            producer.close()
        consumer.close()
        print("[consumer] Closed.")


if __name__ == "__main__":
    main()
