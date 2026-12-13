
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

# Start with only 100 records for testing
MAX_RECORDS = 100

# Delay between messages (seconds)
MESSAGE_DELAY = 0.05


# --------------------------------------------------
# 2. CREATE KAFKA PRODUCER
# --------------------------------------------------

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)


# --------------------------------------------------
# 3. READ CSV AND PUBLISH MESSAGES
# --------------------------------------------------

def publish_logs():

    published = 0

    print("Starting CSV to Kafka producer...")
    print(f"Dataset: {DATASET_PATH}")
    print(f"Kafka topic: {KAFKA_TOPIC}")

    try:
        with open(DATASET_PATH, "r", encoding="utf-8", newline="") as file:

            reader = csv.DictReader(file)

            for row in reader:

                if published >= MAX_RECORDS:
                    break

                log = {
                    "ip_address": row["ip_address"],
                    "method": row["method"],
                    "endpoint": row["path"],
                    "status_code": int(row["status_code"]),
                    "response_time_ms": int(row["response_time_ms"])
                }

                producer.send(KAFKA_TOPIC, value=log)

                published += 1

                if published % 10 == 0:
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
