
import json
import os
from pathlib import Path

import boto3
import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata
from trino.dbapi import connect


# --------------------------------------------------
# 1. ENVIRONMENT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(PROJECT_ROOT / "src" / ".env")

required_env = [
    "POSTGRES_PASSWORD",
    "SILO_ENDPOINT",
    "SILO_ACCESS_KEY",
    "SILO_SECRET_KEY",
]

missing = [key for key in required_env if not os.getenv(key)]

if missing:
    raise EnvironmentError(
        f"Missing environment variables: {', '.join(missing)}"
    )


# --------------------------------------------------
# 2. SILO CONNECTION
# --------------------------------------------------

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("SILO_ENDPOINT"),
    aws_access_key_id=os.getenv("SILO_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("SILO_SECRET_KEY"),
    region_name=os.getenv("SILO_REGION", "us-east-1"),
)

BUCKET = os.getenv("SILO_BUCKET", "access-logs")


# --------------------------------------------------
# 3. POSTGRESQL CONNECTION
# --------------------------------------------------

db = psycopg2.connect(
    host="localhost",
    port=5432,
    database=os.getenv("POSTGRES_DB", "platform"),
    user=os.getenv("POSTGRES_USER", "platform_user"),
    password=os.getenv("POSTGRES_PASSWORD"),
)

pg_cursor = db.cursor()

pg_cursor.execute("""
    CREATE TABLE IF NOT EXISTS processed_logs (
        id BIGSERIAL PRIMARY KEY,
        event_id VARCHAR(100) UNIQUE,
        ip_address VARCHAR(45),
        method VARCHAR(10),
        endpoint TEXT,
        status_code INTEGER,
        response_time_ms INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
""")

pg_cursor.execute("""
    ALTER TABLE processed_logs
    ADD COLUMN IF NOT EXISTS event_id VARCHAR(100)
""")

pg_cursor.execute("""
    CREATE UNIQUE INDEX IF NOT EXISTS idx_processed_logs_event_id
    ON processed_logs(event_id)
""")

db.commit()


# --------------------------------------------------
# 4. TRINO / ICEBERG CONNECTION
# --------------------------------------------------

trino_connection = connect(
    host="localhost",
    port=8080,
    user="csc5355",
    catalog="iceberg",
    schema="raw",
)

trino_cursor = trino_connection.cursor()


# --------------------------------------------------
# 5. KAFKA CONNECTION
# --------------------------------------------------

consumer = KafkaConsumer(
    "access-logs",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="access-log-processor",
    max_poll_records=1,
)


# --------------------------------------------------
# 6. VALIDATION
# --------------------------------------------------

required_fields = [
    "event_id",
    "ip_address",
    "method",
    "endpoint",
    "status_code",
    "response_time_ms",
]


def validate_log(log):

    if not isinstance(log, dict):
        raise ValueError("Message must be a JSON object")

    missing_fields = [
        field for field in required_fields
        if field not in log
    ]

    if missing_fields:
        raise ValueError(f"Missing fields: {missing_fields}")

    if not isinstance(log["event_id"], str) or not log["event_id"].strip():
        raise ValueError("Invalid event_id")

    if len(log["event_id"]) > 100:
        raise ValueError("event_id exceeds 100 characters")

    for field in ["ip_address", "method", "endpoint"]:
        if not isinstance(log[field], str) or not log[field].strip():
            raise ValueError(f"Invalid field: {field}")

    if isinstance(log["status_code"], bool) or not isinstance(log["status_code"], int):
        raise ValueError("status_code must be an integer")

    if isinstance(log["response_time_ms"], bool) or not isinstance(log["response_time_ms"], int):
        raise ValueError("response_time_ms must be an integer")

    if log["response_time_ms"] < 0:
        raise ValueError("response_time_ms cannot be negative")


# --------------------------------------------------
# 7. KAFKA OFFSET COMMIT
# --------------------------------------------------

def commit_message(message):

    partition = TopicPartition(
        message.topic,
        message.partition
    )

    offset = OffsetAndMetadata(
        message.offset + 1,
        ""
    )

    consumer.commit({
        partition: offset
    })


# --------------------------------------------------
# 8. POSTGRESQL IDEMPOTENT INSERT
# --------------------------------------------------

def save_to_postgres(log):

    pg_cursor.execute("""
        INSERT INTO processed_logs (
            event_id,
            ip_address,
            method,
            endpoint,
            status_code,
            response_time_ms
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING id, created_at
    """, (
        log["event_id"],
        log["ip_address"],
        log["method"],
        log["endpoint"],
        log["status_code"],
        log["response_time_ms"],
    ))

    result = pg_cursor.fetchone()

    if result is None:

        pg_cursor.execute("""
            SELECT id, created_at
            FROM processed_logs
            WHERE event_id = %s
        """, (log["event_id"],))

        result = pg_cursor.fetchone()

        if result is None:
            raise RuntimeError("Could not retrieve existing PostgreSQL record")

        log_id, created_at = result
        print(f"Existing PostgreSQL event reused: {log['event_id']}")

    else:

        log_id, created_at = result
        print(f"New PostgreSQL record created: {log_id}")

    # Commit the checkpoint before processing external destinations.
    db.commit()

    return log_id, created_at


# --------------------------------------------------
# 9. SILO IDEMPOTENT UPLOAD
# --------------------------------------------------

def save_to_silo(log):

    object_key = (
        f"processed-logs/by-event-id/"
        f"{log['event_id']}.json"
    )

    s3.put_object(
        Bucket=BUCKET,
        Key=object_key,
        Body=json.dumps(log).encode("utf-8"),
        ContentType="application/json",
    )

    return object_key


# --------------------------------------------------
# 10. ICEBERG DUPLICATE CHECK
# --------------------------------------------------

def save_to_iceberg(log_id, created_at, log):

    trino_cursor.execute("""
        SELECT COUNT(*)
        FROM iceberg.raw.access_logs
        WHERE event_id = ?
    """, (log["event_id"],))

    result = trino_cursor.fetchone()

    if result[0] > 0:
        print(f"Iceberg event already exists: {log['event_id']}")
        return

    trino_cursor.execute("""
        INSERT INTO iceberg.raw.access_logs (
            id,
            event_id,
            ip_address,
            method,
            endpoint,
            status_code,
            response_time_ms,
            created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        log_id,
        log["event_id"],
        log["ip_address"],
        log["method"],
        log["endpoint"],
        log["status_code"],
        log["response_time_ms"],
        created_at,
    ))

    print(f"Iceberg record inserted: {log['event_id']}")


# --------------------------------------------------
# 11. MAIN PROCESSING LOOP
# --------------------------------------------------

print("Connected to PostgreSQL.")
print("Connected to Silo.")
print("Connected to Trino / Iceberg.")
print("\nKafka consumer started. Waiting for messages...")

try:

    for message in consumer:

        try:

            # A. Decode JSON
            log = json.loads(message.value.decode("utf-8"))

            # B. Validate
            validate_log(log)

            # C. PostgreSQL
            log_id, created_at = save_to_postgres(log)

            # D. Silo
            object_key = save_to_silo(log)

            # E. Iceberg
            save_to_iceberg(log_id, created_at, log)

            # F. Commit Kafka offset only after successful processing
            commit_message(message)

            print("\nMessage processed successfully!")
            print(f"Event ID: {log['event_id']}")
            print(f"PostgreSQL ID: {log_id}")
            print(f"Silo object: {object_key}")
            print("Iceberg table: iceberg.raw.access_logs")
            print("----------------------------------")

        except (
            json.JSONDecodeError,
            UnicodeDecodeError,
            ValueError,
        ) as error:

            print(f"Invalid message skipped: {error}")

            # Explicitly commit only this invalid message.
            commit_message(message)

        except Exception as error:

            print(f"\nProcessing error: {error}")
            print("Kafka offset was not committed.")
            print("Stop and investigate before restarting.")

            db.rollback()
            raise

except KeyboardInterrupt:

    print("\nStopping Kafka consumer...")

finally:

    pg_cursor.close()
    db.close()

    trino_cursor.close()
    trino_connection.close()

    consumer.close()

    print("All connections closed.")
