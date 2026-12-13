
import csv
import json
import time
from pathlib import Path

from kafka import KafkaProducer


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATASET_PATH = PROJECT_ROOT / "data" / "raw" / "access_logs.csv"

KAFKA_TOPIC = "access-logs"
KAFKA_SERVER = "localhost:9092"

# Process the complete dataset (5,000 records)
MAX_RECORDS = 5000

# Delay between messages (seconds)
MESSAGE_DELAY = 0.05


# --------------------------------------------------
# 2. CREATE KAFKA PRODUCER
# --------------------------------------------------

def create_producer():

    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda value: json.dumps(value).encode("utf-8")
    )


# --------------------------------------------------
# 3. READ CSV AND PUBLISH MESSAGES
# --------------------------------------------------

def publish_logs():

    if not DATASET_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATASET_PATH}"
        )

    producer = create_producer()
    published = 0

    print("Starting CSV to Kafka producer...")
    print(f"Dataset: {DATASET_PATH}")
    print(f"Kafka topic: {KAFKA_TOPIC}")
    print(f"Maximum records: {MAX_RECORDS}")

    try:

        with open(
            DATASET_PATH,
            "r",
            encoding="utf-8",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for row_number, row in enumerate(reader, start=1):

                if published >= MAX_RECORDS:
                    break

                # Create a stable event ID from the CSV row number
                log = {
                    "event_id": f"web-server-logs-{row_number:05d}",
                    "ip_address": row["ip_address"],
                    "method": row["method"],
                    "endpoint": row["path"],
                    "status_code": int(row["status_code"]),
                    "response_time_ms": int(row["response_time_ms"])
                }

                # Publish message and wait for broker acknowledgement
                producer.send(
                    KAFKA_TOPIC,
                    value=log
                ).get(timeout=30)

                published += 1

                if published % 100 == 0:
                    print(f"Published {published} messages...")

                time.sleep(MESSAGE_DELAY)

        producer.flush()

        print("\nPublishing completed!")
        print(f"Total messages published: {published}")

    except Exception as error:

        print(f"Producer error: {error}")
        raise

    finally:

        producer.close()


# --------------------------------------------------
# 4. EXECUTION
# --------------------------------------------------

if __name__ == "__main__":
    publish_logs()
