"""Consumer service (Laptop B):
Consumes real-time grid events from Kafka, validates schema & watermark lateness,
calls Inference API on Node D, writes Bronze Parquet batches to Silo (MinIO),
and routes poisoned/late records to DLQ.
"""
import io
import os
import json
import time
import logging
import pathlib
from datetime import datetime, timezone, timedelta
import boto3
from botocore.client import Config
import pandas as pd
import requests
from confluent_kafka import Consumer, Producer as KafkaProducer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("consumer")

# Environment Variables
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "100.73.189.14:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "grid.raw")
KAFKA_TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "grid.dlq")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "grid-consumer")
ALLOWED_LATENESS_MINUTES = int(os.getenv("ALLOWED_LATENESS_MINUTES", "180"))

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "pipeline")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "change-me-min-8-chars")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")

INFERENCE_URL = os.getenv("INFERENCE_URL", "http://100.122.2.11:8000")
HEARTBEAT_FILE = pathlib.Path("/tmp/healthy")

BATCH_SIZE = 100
BATCH_TIMEOUT_SECONDS = 15


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def flush_batch_to_s3(s3_client, records: list[dict]):
    """Flushes a batch of valid records to MinIO Bronze silo as Parquet."""
    if not records:
        return

    df = pd.DataFrame(records)
    now = datetime.now(timezone.utc)
    key = (
        f"bronze/stream/year={now.year:04d}/month={now.month:02d}/day={now.day:02d}/hour={now.hour:02d}/"
        f"stream_{int(now.timestamp())}_{len(records)}.parquet"
    )

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    try:
        s3_client.put_object(
            Bucket=LAKE_BUCKET,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )
        logger.info("Successfully flushed %d records to s3://%s/%s", len(records), LAKE_BUCKET, key)
    except Exception as exc:
        logger.error("Failed writing batch to MinIO: %s", exc)


def send_to_dlq(dlq_producer: KafkaProducer, raw_value: bytes, error_reason: str):
    """Sends invalid or late records to Dead Letter Queue."""
    try:
        payload = {
            "error": error_reason,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "raw_payload": raw_value.decode("utf-8", errors="replace"),
        }
        dlq_producer.produce(KAFKA_TOPIC_DLQ, json.dumps(payload).encode("utf-8"))
        dlq_producer.poll(0)
        logger.warning("Routed invalid event to DLQ: %s", error_reason)
    except Exception as exc:
        logger.error("Failed sending message to DLQ: %s", exc)


def call_inference_api(event: dict):
    """Calls Inference API on Node D: POST /predict."""
    try:
        url = f"{INFERENCE_URL.rstrip('/')}/predict"
        payload = {
            "input_record_id": event.get("event_id") or f"{event.get('respondent')}_{event.get('period')}",
            "period": event.get("period"),
            "region": event.get("respondent") or event.get("ba", "US48"),
            "value": event.get("value"),
            "type": event.get("type", "D"),
        }
        resp = requests.post(url, json=payload, timeout=2)
        if resp.status_code == 200:
            logger.debug("Inference API response for %s: %s", payload["input_record_id"], resp.json())
    except Exception as exc:
        # Non-blocking: Inference failure does not halt consumption
        logger.warning("Inference API call skipped/failed: %s", exc)


def main():
    logger.info("Starting Consumer on Laptop B connecting to Kafka %s", KAFKA_BOOTSTRAP)
    s3_client = get_s3_client()

    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
    }

    consumer = Consumer(consumer_conf)
    dlq_producer = KafkaProducer(producer_conf)
    consumer.subscribe([KAFKA_TOPIC_RAW])

    seen_ids = set()
    buffer = []
    last_flush_time = time.time()

    while True:
        # Update heartbeat for docker healthcheck
        HEARTBEAT_FILE.touch()

        msg = consumer.poll(timeout=1.0)

        if msg is None:
            # Check timeout for flushing current buffer
            if buffer and (time.time() - last_flush_time >= BATCH_TIMEOUT_SECONDS):
                flush_batch_to_s3(s3_client, buffer)
                buffer = []
                last_flush_time = time.time()
            continue

        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                logger.error("Kafka error: %s", msg.error())
            continue

        # Parse and validate event
        raw_val = msg.value()
        try:
            event = json.loads(raw_val.decode("utf-8"))
        except Exception:
            send_to_dlq(dlq_producer, raw_val, "JSON_DECODE_ERROR")
            continue

        # Check required fields
        required_fields = ["period", "value"]
        if any(f not in event for f in required_fields):
            send_to_dlq(dlq_producer, raw_val, f"MISSING_FIELDS_{required_fields}")
            continue

        # Deduplication check
        event_id = event.get("event_id") or f"{event.get('respondent')}_{event.get('period')}_{event.get('type')}"
        if event_id in seen_ids:
            logger.debug("Duplicate event skipped: %s", event_id)
            continue
        seen_ids.add(event_id)
        if len(seen_ids) > 10000:
            seen_ids.clear()

        # Watermark / Lateness check
        try:
            period_str = str(event["period"]).replace("Z", "+00:00")
            event_time = datetime.fromisoformat(period_str)
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)
            now = datetime.now(timezone.utc)
            lateness = now - event_time
            if lateness > timedelta(minutes=ALLOWED_LATENESS_MINUTES):
                event["is_late"] = True
                send_to_dlq(dlq_producer, raw_val, f"EXCEEDED_ALLOWED_LATENESS_{lateness.total_seconds() / 60:.1f}m")
                continue
            event["is_late"] = False
        except Exception as exc:
            logger.warning("Could not parse event timestamp '%s': %s", event.get("period"), exc)

        # Call Inference API on Node D
        call_inference_api(event)

        # Append to buffer for S3 Parquet batching
        buffer.append(event)
        if len(buffer) >= BATCH_SIZE or (time.time() - last_flush_time >= BATCH_TIMEOUT_SECONDS):
            flush_batch_to_s3(s3_client, buffer)
            buffer = []
            last_flush_time = time.time()


if __name__ == "__main__":
    main()
