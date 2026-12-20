from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import sys
import time
from typing import Any

import requests

from .config import Settings, get_settings
from .contract import build_dlq_event
from .dedup import DeduplicationFilter
from .retry import call_with_retry
from .storage import StreamStorageManager
from .validator import SchemaValidator
from .watermark import WatermarkTracker

logger = logging.getLogger("stream_consumer")
HEARTBEAT_PATH = Path("/tmp/healthy")

class StreamConsumer:
    def __init__(
        self,
        settings: Settings | None = None,
        consumer_client: Any | None = None,
        dlq_producer_client: Any | None = None,
        validator: SchemaValidator | None = None,
        storage: StreamStorageManager | None = None,
        http_session: requests.Session | None = None,
        dedup_filter: DeduplicationFilter | None = None,
        watermark_tracker: WatermarkTracker | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.validator = validator or SchemaValidator()
        self.storage = storage or StreamStorageManager(self.settings)
        self.http_session = http_session or requests.Session()

        self.dedup = dedup_filter if dedup_filter is not None else DeduplicationFilter(capacity=10000)
        self.watermark = watermark_tracker or WatermarkTracker(
            allowed_lateness_minutes=self.settings.allowed_lateness_minutes
        )

        self.stats = {
            "processed_ok": 0,
            "duplicates_skipped": 0,
            "dlq_routed": 0,
            "late_events": 0,
            "retries_attempted": 0,
        }

        if consumer_client is not None:
            self.consumer = consumer_client
        else:
            from confluent_kafka import Consumer

            consumer_conf = {
                "bootstrap.servers": self.settings.bootstrap_servers,
                "group.id": self.settings.consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "client.id": "stream-consumer-node-a",
            }
            logger.info(
                "Menginisialisasi Kafka Consumer ke %s (group: %s)...",
                self.settings.bootstrap_servers,
                self.settings.consumer_group,
            )
            self.consumer = Consumer(consumer_conf)
            topics = [
                self.settings.topic_demand,
                self.settings.topic_generation,
                self.settings.topic_fuel_generation,
                self.settings.topic_weather,
            ]
            logger.info("Subscribing ke topic streaming: %s", topics)
            self.consumer.subscribe(topics)

        if dlq_producer_client is not None:
            self.dlq_producer = dlq_producer_client
        else:
            from confluent_kafka import Producer

            dlq_conf = {
                "bootstrap.servers": self.settings.bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 3,
                "client.id": "consumer-dlq-producer",
            }
            self.dlq_producer = Producer(dlq_conf)

    def forward_to_inference(self, event: dict[str, Any]) -> bool:

        url = f"{self.settings.inference_url.rstrip('/')}/predict"
        payload = {
            "event_id": event.get("event_id"),
            "datetime": event.get("data", {}).get("datetime"),
            "total_load_mw": event.get("data", {}).get("total_load_mw"),
            "zone": event.get("data", {}).get("zone"),
        }

        def _do_post() -> requests.Response:
            headers = {}
            if self.settings.inference_api_token and self.settings.inference_api_token != "change-me":
                headers["Authorization"] = f"Bearer {self.settings.inference_api_token}"
            resp = self.http_session.post(
                url,
                json=payload,
                headers=headers,
                timeout=self.settings.inference_timeout_seconds,
            )
            if resp.status_code not in (200, 201):
                raise requests.RequestException(
                    f"Inference API mengembalikan non-2xx status: {resp.status_code}"
                )
            return resp

        def _on_retry(attempt: int, exc: Exception, delay: float) -> None:
            self.stats["retries_attempted"] += 1
            logger.debug(
                "Retry ke-%d untuk event %s setelah error (%s). Delay: %.2fs",
                attempt,
                event.get("event_id"),
                exc,
                delay,
            )

        try:
            call_with_retry(
                _do_post,
                max_retries=3,
                base_delay=0.2,
                backoff_factor=2.0,
                jitter=True,
                retryable_exceptions=(requests.RequestException, ConnectionError, TimeoutError),
                on_retry=_on_retry,
            )
            logger.debug("Berhasil meneruskan event %s ke Inference API", event.get("event_id"))
            return True
        except Exception as exc:
            logger.warning(
                "Inference API Node D (%s) gagal untuk event %s setelah proses retry: %s",
                url,
                event.get("event_id"),
                exc,
            )
            return False

    def route_to_dlq(
        self,
        original_record: Any,
        error_msg: str,
        failed_stage: str,
        target_topic: str | None = None,
        zone: str = "UNKNOWN",
        event_time: str | None = None,
        *,
        require_delivery: bool = False,
    ) -> dict[str, Any]:

        dlq_event = build_dlq_event(
            original_record=original_record,
            error=error_msg,
            failed_stage=failed_stage,
            event_time=event_time,
            target_topic=target_topic,
            zone=zone,
            source="stream_consumer_node_a",
        )
        try:
            dlq_bytes = json.dumps(dlq_event, ensure_ascii=False, allow_nan=False).encode("utf-8")
        except ValueError:
            # Preserve invalid numbers for diagnostics without emitting invalid JSON.
            dlq_event["data"]["original_record"] = json.dumps(original_record, ensure_ascii=False)
            dlq_bytes = json.dumps(dlq_event, ensure_ascii=False, allow_nan=False).encode("utf-8")
        partition_key = str(zone).encode("utf-8")

        delivery_errors = []

        def on_delivery(err: Any, _msg: Any) -> None:
            delivery_errors.append(err)

        self.dlq_producer.produce(
            topic=self.settings.topic_dlq,
            key=partition_key,
            value=dlq_bytes,
            **({"on_delivery": on_delivery} if require_delivery else {}),
        )
        if require_delivery:
            pending = self.dlq_producer.flush(timeout=5.0)
            if pending or delivery_errors != [None]:
                # Stop before polling a higher offset from this partition.
                raise RuntimeError(f"Inference DLQ delivery unconfirmed: {delivery_errors}")
        else:
            self.dlq_producer.poll(0)
        self.stats["dlq_routed"] += 1

        logger.warning(
            "Event dikirim ke DLQ [stage=%s]: %s (target_topic: %s)",
            failed_stage,
            error_msg,
            target_topic,
        )
        return dlq_event

    def process_message(self, msg: Any) -> dict[str, Any] | None:

        if msg is None:
            return None

        if hasattr(msg, "error") and msg.error():
            logger.error("Error pada pesan Kafka: %s", msg.error())
            return None

        topic = msg.topic() if hasattr(msg, "topic") else "unknown_topic"
        raw_bytes = msg.value() if hasattr(msg, "value") else b""

        try:
            event = json.loads(raw_bytes.decode("utf-8"))
        except Exception as exc:
            raw_text = raw_bytes.decode("utf-8", errors="replace") if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes)
            self.route_to_dlq(
                original_record=raw_text,
                error_msg=f"Corrupt JSON payload: {exc}",
                failed_stage="deserialization",
                target_topic=topic,
                zone="UNKNOWN",
            )

            if hasattr(self.consumer, "commit"):
                self.consumer.commit(msg, asynchronous=False)
            return {"status": "dlq", "reason": "corrupt_json", "error": str(exc)}

        is_demand = topic == self.settings.topic_demand
        is_weather = topic == self.settings.topic_weather
        schema_topic = "demand" if is_demand else "weather" if is_weather else topic
        valid, err_msg = self.validator.validate_event(schema_topic, event)
        if not valid:
            zone = event.get("partition_key") or event.get("data", {}).get("zone", "UNKNOWN")
            event_time = event.get("event_time") or event.get("data", {}).get("datetime")
            self.route_to_dlq(
                original_record=event,
                error_msg=err_msg or "Validasi schema gagal",
                failed_stage="schema_validation",
                target_topic=topic,
                zone=zone,
                event_time=event_time,
            )
            if hasattr(self.consumer, "commit"):
                self.consumer.commit(msg, asynchronous=False)
            return {"status": "dlq", "reason": "schema_validation_error", "error": err_msg}

        event_id = event.get("event_id")
        if event_id and self.dedup.is_duplicate(event_id, remember=False):
            self.stats["duplicates_skipped"] += 1

            if hasattr(self.consumer, "commit"):
                self.consumer.commit(msg, asynchronous=False)
            return {"status": "duplicate", "event_id": event_id, "topic": topic}

        event_time_str = event.get("event_time") or event.get("data", {}).get("datetime")
        if event_time_str:
            is_late, lateness_mins = self.watermark.check_lateness(event_time_str)
            if is_late:
                self.stats["late_events"] += 1
                zone = event.get("partition_key") or event.get("data", {}).get("zone", "UNKNOWN")
                err_late = f"Event terlambat {lateness_mins:.1f} menit (melebihi limit {self.settings.allowed_lateness_minutes} menit)"
                self.route_to_dlq(
                    original_record=event,
                    error_msg=err_late,
                    failed_stage="watermark_lateness",
                    target_topic=topic,
                    zone=zone,
                    event_time=event_time_str,
                )
                if hasattr(self.consumer, "commit"):
                    self.consumer.commit(msg, asynchronous=False)
                if event_id:
                    self.dedup.remember(event_id)
                return {"status": "dlq", "reason": "too_late", "lateness_minutes": lateness_mins}

        storage_result = self.storage.save_stream_event(topic, event)

        forwarded = False
        if is_demand and self.settings.inference_url:
            forwarded = self.forward_to_inference(event)
            if not forwarded:
                self.route_to_dlq(
                    original_record=event,
                    error_msg="Inference forwarding failed; replay the original demand observation",
                    failed_stage="inference_forwarding",
                    target_topic=topic,
                    zone=event.get("partition_key") or event["data"]["zone"],
                    event_time=event_time_str,
                    require_delivery=True,
                )
                if hasattr(self.consumer, "commit"):
                    self.consumer.commit(msg, asynchronous=False)
                return {
                    "status": "dlq",
                    "reason": "inference_forwarding",
                    "event_id": event_id,
                    "topic": topic,
                    "forwarded_to_inference": False,
                    "storage": storage_result,
                }

        if hasattr(self.consumer, "commit"):
            self.consumer.commit(msg, asynchronous=False)
        if event_id:
            self.dedup.remember(event_id)

        self.stats["processed_ok"] += 1

        return {
            "status": "ok",
            "event_id": event.get("event_id"),
            "topic": topic,
            "forwarded_to_inference": forwarded,
            "storage": storage_result,
        }

    def run(
        self,
        max_messages: int | None = None,
        poll_timeout: float = 1.0,
        touch_heartbeat: bool = True,
    ) -> int:

        processed_count = 0
        logger.info(
            "Consumer loop aktif (max_messages: %s, poll_timeout: %.1fs)...",
            max_messages,
            poll_timeout,
        )

        try:
            while True:
                msg = self.consumer.poll(poll_timeout)

                if touch_heartbeat:
                    try:
                        HEARTBEAT_PATH.touch()
                    except Exception:
                        pass

                if msg is None:
                    continue

                res = self.process_message(msg)
                if res is not None:
                    processed_count += 1
                    if processed_count % 10 == 0 or processed_count == 1:
                        logger.info(
                            "[%d] Memproses event status=%s (topic=%s, id=%s)",
                            processed_count,
                            res.get("status"),
                            res.get("topic"),
                            res.get("event_id"),
                        )

                if max_messages is not None and processed_count >= max_messages:
                    logger.info("Mencapai batas max_messages=%d. Selesai.", max_messages)
                    break

        except KeyboardInterrupt:
            logger.info("Consumer dihentikan oleh user (KeyboardInterrupt).")
        finally:
            logger.info("Menutup koneksi consumer...")
            try:
                if hasattr(self.consumer, "close"):
                    self.consumer.close()
                if hasattr(self.dlq_producer, "flush"):
                    self.dlq_producer.flush(timeout=5.0)
            except Exception as e:
                logger.warning("Error saat menutup consumer/dlq: %s", e)

        logger.info(
            "Consumer selesai. Total pesan diproses: %d (Statistik: %s)",
            processed_count,
            self.stats,
        )
        return processed_count

def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(levelname)s [%(name)s]: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Streaming Consumer Electricity Maps (Laptop 1 - Node A)")
    parser.add_argument("--limit", type=int, default=None, help="Batas jumlah pesan yang diproses")
    parser.add_argument("--timeout", type=float, default=1.0, help="Poll timeout Kafka (detik)")
    parser.add_argument("--bootstrap", type=str, default=None, help="Kafka bootstrap servers override")
    parser.add_argument("--group", type=str, default=None, help="Consumer group id override")

    args = parser.parse_args()

    settings = get_settings()
    if args.bootstrap:
        object.__setattr__(settings, "bootstrap_servers", args.bootstrap)
    if args.group:
        object.__setattr__(settings, "consumer_group", args.group)

    consumer = StreamConsumer(settings=settings)
    consumer.run(max_messages=args.limit, poll_timeout=args.timeout)

if __name__ == "__main__":
    main()
