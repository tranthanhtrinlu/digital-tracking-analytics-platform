import csv
import json
import time
from pathlib import Path
from kafka import KafkaProducer

CSV_PATH = Path("data/raw/tracking.csv")
TOPIC = "tracking_events"

producer = KafkaProducer(
    bootstrap_servers=["localhost:19092"],
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
)

def clean_value(value):
    if value is None:
        return None
    value = str(value).strip()
    if value == "" or value.lower() in ["null", "none", "nan"]:
        return None
    return value

def main():
    if not CSV_PATH.exists():
        print(f"[ERROR] File not found: {CSV_PATH}")
        return

    sent = 0

    with open(CSV_PATH, mode="r", encoding="utf-8", errors="ignore") as f:
        reader = csv.DictReader(f)

        for row in reader:
            event = {k: clean_value(v) for k, v in row.items()}

            producer.send(TOPIC, event)
            sent += 1

            if sent % 1000 == 0:
                print(f"[INFO] Sent {sent} events to Kafka topic: {TOPIC}")

            time.sleep(0.005)

    producer.flush()
    print(f"[DONE] Total sent events: {sent}")

if __name__ == "__main__":
    main()