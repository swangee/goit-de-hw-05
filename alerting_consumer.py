#!/usr/bin/env python3
import json
import signal
import sys

from kafka import KafkaConsumer, KafkaProducer

from configs import kafka_config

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


def main():
    group_id = "sensor-alerter"

    print(
        f"[alerting_consumer] Starting. Brokers='{kafka_config['bootstrap_servers']}', group_id='{group_id}', topics='{TEMP_ALERTS_TOPIC}', '{HUM_ALERTS_TOPIC}'")

    consumer = KafkaConsumer(
        TEMP_ALERTS_TOPIC,
        HUM_ALERTS_TOPIC,
        bootstrap_servers=kafka_config["bootstrap_servers"],
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        key_deserializer=lambda b: json.loads(b.decode("utf-8")) if b is not None else None,
        consumer_timeout_ms=0,  # block indefinitely
    )

    shutting_down = {"flag": False}

    def handle_shutdown(signum, frame):
        if not shutting_down["flag"]:
            print("\n[alerting_consumer] Shutdown signal received, closing...")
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
                        message = payload.get("message")
                        time = payload.get("event_time")

                        # Out of range: log and publish alert
                        print(
                            f"[alerting_consumer] ALERT: time={time} sensor_id={sensor_id} sensor_name={sensor_name} value={value} message={message}")

                    except Exception as e:
                        # Log and continue with next message in batch
                        print(
                            f"[alerting_consumer] Error processing message at {msg.topic}[{msg.partition}] offset {msg.offset}: {e}",
                            file=sys.stderr)

            # Commit offsets after processing the batch (at-least-once semantics)
            try:
                consumer.commit()
            except Exception as e:
                print(f"[alerting_consumer] Commit failed: {e}", file=sys.stderr)

    finally:
        consumer.close()
        print("[consumer] Closed.")


if __name__ == "__main__":
    main()
