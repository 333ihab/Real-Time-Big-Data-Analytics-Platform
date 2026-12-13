
import json
import os
import uuid
from pathlib import Path
from datetime import datetime, timezone

import boto3
import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer
from trino.dbapi import connect


# --------------------------------------------------
# 1. LOAD ENVIRONMENT VARIABLES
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
# 3. KAFKA CONNECTION
# --------------------------------------------------

consumer = KafkaConsumer(
    "access-logs",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="access-log-processor",
)


# --------------------------------------------------
# 4. POSTGRESQL CONNECTION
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
    ip_address VARCHAR(45),
    method VARCHAR(10),
    endpoint TEXT,
    status_code INTEGER,
    response_time_ms INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)
""")

db.commit()


# --------------------------------------------------
# 5. TRINO / ICEBERG CONNECTION
# --------------------------------------------------

trino_connection = connect(
    host="localhost",
    port=8080,
    user="csc5355",
    catalog="iceberg",
    schema="raw",
)

trino_cursor = trino_connection.cursor()

print("Connected to PostgreSQL.")
print("Connected to Silo.")
print("Connected to Trino / Iceberg.")


# --------------------------------------------------
# 6. REQUIRED JSON FIELDS
# --------------------------------------------------

required_fields = [
    "ip_address",
    "method",
    "endpoint",
    "status_code",
    "response_time_ms",
]


# --------------------------------------------------
# 7. KAFKA CONSUMER PROCESSING
# --------------------------------------------------

print("\nKafka consumer started. Waiting for messages...")

try:

    for message in consumer:

        # ------------------------------------------
        # A. DECODE AND VALIDATE JSON
        # ------------------------------------------

        try:
            log = json.loads(message.value.decode("utf-8"))

            if not isinstance(log, dict):
                raise ValueError("Message must be a JSON object")

            missing_fields = [
                field for field in required_fields
                if field not in log
            ]

            if missing_fields:
                raise ValueError(
                    f"Missing fields: {missing_fields}"
                )

        except (
            json.JSONDecodeError,
            UnicodeDecodeError,
            AttributeError,
            ValueError,
        ) as error:

            print(f"Invalid message skipped: {error}")

            consumer.commit()
            continue

        try:

            # --------------------------------------
            # B. INSERT INTO POSTGRESQL
            # --------------------------------------

            pg_cursor.execute("""
                INSERT INTO processed_logs
                (
                    ip_address,
                    method,
                    endpoint,
                    status_code,
                    response_time_ms
                )
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id, created_at
            """, (
                log["ip_address"],
                log["method"],
                log["endpoint"],
                log["status_code"],
                log["response_time_ms"],
            ))

            log_id, created_at = pg_cursor.fetchone()

            # --------------------------------------
            # C. UPLOAD JSON TO SILO
            # --------------------------------------

            object_key = (
                f"processed-logs/"
                f"{datetime.now(timezone.utc):%Y/%m/%d}/"
                f"{log_id}-{uuid.uuid4().hex}.json"
            )

            s3.put_object(
                Bucket=BUCKET,
                Key=object_key,
                Body=json.dumps(log).encode("utf-8"),
                ContentType="application/json",
            )

            # --------------------------------------
            # D. INSERT INTO ICEBERG
            # --------------------------------------

            trino_cursor.execute("""
                INSERT INTO iceberg.raw.access_logs
                (
                    id,
                    ip_address,
                    method,
                    endpoint,
                    status_code,
                    response_time_ms,
                    created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                log_id,
                log["ip_address"],
                log["method"],
                log["endpoint"],
                log["status_code"],
                log["response_time_ms"],
                created_at,
            ))

            # --------------------------------------
            # E. COMMIT POSTGRESQL AND KAFKA
            # --------------------------------------

            db.commit()
            consumer.commit()

            print("\nMessage processed successfully!")
            print(f"PostgreSQL ID: {log_id}")
            print(f"Silo object: {object_key}")
            print("Iceberg table: iceberg.raw.access_logs")
            print("----------------------------------")

        except Exception as error:

            db.rollback()

            print(f"Processing error: {error}")
            print("Kafka offset not committed. Message can be retried.")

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
