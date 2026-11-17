"""Pengujian Komprehensif Keandalan Ingestion (Task 7): Retry, Deduplikasi, Watermark/Lateness, DLQ."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
import pytest
import requests

from services.consumer.app.config import Settings
from services.consumer.app.consumer import StreamConsumer
from services.consumer.app.contract import build_demand_event
from services.consumer.app.dedup import DeduplicationFilter
from services.consumer.app.retry import call_with_retry
from services.consumer.app.storage import StreamStorageManager
from services.consumer.app.validator import SchemaValidator
from services.consumer.app.watermark import WatermarkTracker


class MockKafkaMessage:
    def __init__(self, topic: str, value: bytes, key: bytes = b"ID"):
        self._topic = topic
        self._value = value
        self._key = key

    def topic(self) -> str:
        return self._topic

    def value(self) -> bytes:
        return self._value

    def key(self) -> bytes:
        return self._key

    def error(self) -> Any:
        return None


class MockKafkaConsumer:
    def __init__(self, messages: list[MockKafkaMessage] | None = None) -> None:
        self.messages = list(messages or [])
        self.committed_messages: list[Any] = []
        self.closed = False

    def poll(self, timeout: float = 1.0) -> Any:
        if self.messages:
            return self.messages.pop(0)
        return None

    def commit(self, message: Any = None, asynchronous: bool = False) -> None:
        self.committed_messages.append(message)

    def close(self) -> None:
        self.closed = True


class MockDLQProducer:
    def __init__(self) -> None:
        self.dlq_messages: list[dict[str, Any]] = []

    def produce(self, topic: str, key: bytes | None = None, value: bytes | None = None) -> None:
        self.dlq_messages.append({
            "topic": topic,
            "key": key,
            "value": value,
        })

    def poll(self, timeout: float = 0.0) -> int:
        return 0

    def flush(self, timeout: float = 5.0) -> int:
        return 0


# -------------------------------------------------------------------------
# Unit Tests Modul Keandalan
# -------------------------------------------------------------------------

def test_deduplication_filter_lru():
    dedup = DeduplicationFilter(capacity=3)

    assert dedup.is_duplicate("evt-1") is False
    assert dedup.is_duplicate("evt-2") is False
    assert dedup.is_duplicate("evt-3") is False

    # Duplikat harus bernilai True
    assert dedup.is_duplicate("evt-1") is True
    assert dedup.is_duplicate("evt-2") is True

    # Tambah elemen ke-4 -> evt-3 (tertua setelah evt-1 & evt-2 direfresh) harus di-evict
    assert dedup.is_duplicate("evt-4") is False
    assert len(dedup) == 3
    assert dedup.stats()["duplicates_detected"] == 2


def test_retry_helper_success_after_failure():
    attempts = 0

    def unreliable_service():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise requests.ConnectionError("Koneksi gagal sementara")
        return "SUCCESS_DATA"

    retry_count = 0

    def on_retry_cb(attempt, exc, delay):
        nonlocal retry_count
        retry_count += 1

    res = call_with_retry(
        unreliable_service,
        max_retries=3,
        base_delay=0.01,
        backoff_factor=1.5,
        jitter=False,
        on_retry=on_retry_cb,
    )

    assert res == "SUCCESS_DATA"
    assert attempts == 3
    assert retry_count == 2


def test_retry_helper_reaches_max_retries():
    attempts = 0

    def permanent_failure():
        nonlocal attempts
        attempts += 1
        raise ValueError("Fatal error")

    with pytest.raises(ValueError):
        call_with_retry(
            permanent_failure,
            max_retries=2,
            base_delay=0.01,
            jitter=False,
        )

    assert attempts == 2


def test_watermark_lateness_detection():
    tracker = WatermarkTracker(allowed_lateness_minutes=180)  # 3 jam limit

    # Event 1: Jam 12:00 -> Membentuk watermark awal
    is_late, lateness = tracker.check_lateness("2024-01-01T12:00:00Z")
    assert is_late is False
    assert tracker.current_watermark_iso == "2024-01-01T12:00:00Z"

    # Event 2: Jam 11:00 -> Terlambat 60 menit, tapi masih di bawah 180 menit
    is_late, lateness = tracker.check_lateness("2024-01-01T11:00:00Z")
    assert is_late is False
    assert lateness == 60.0

    # Event 3: Jam 07:00 -> Terlambat 300 menit (5 jam), melebihi batas 180 menit
    is_late, lateness = tracker.check_lateness("2024-01-01T07:00:00Z")
    assert is_late is True
    assert lateness == 300.0
    assert tracker.stats()["late_events_detected"] == 1


# -------------------------------------------------------------------------
# Integration Tests Consumer Pipeline Keandalan
# -------------------------------------------------------------------------

@pytest.fixture
def consumer_reliability_env(tmp_path: Path):
    storage_dir = tmp_path / "raw_storage"
    storage_dir.mkdir(parents=True, exist_ok=True)

    settings = Settings(
        bootstrap_servers="localhost:9092",
        topic_demand="demand",
        topic_generation="generation",
        topic_fuel_generation="fuel_generation",
        topic_dlq="dlq",
        consumer_group="reliability-test-group",
        local_raw_dir=str(storage_dir),
        allowed_lateness_minutes=180,
    )
    validator = SchemaValidator()
    storage = StreamStorageManager(settings=settings)
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 200
    mock_session.post.return_value = mock_resp

    return {
        "settings": settings,
        "validator": validator,
        "storage": storage,
        "session": mock_session,
        "storage_dir": storage_dir,
    }


def test_consumer_skips_duplicate_event(consumer_reliability_env: dict[str, Any]):
    settings = consumer_reliability_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_reliability_env["validator"],
        storage=consumer_reliability_env["storage"],
        http_session=consumer_reliability_env["session"],
    )

    valid_event = build_demand_event("ID", "2024-01-01T01:00:00Z", 25000.0)
    raw_bytes = json.dumps(valid_event).encode("utf-8")
    msg1 = MockKafkaMessage(topic="demand", value=raw_bytes)
    msg2 = MockKafkaMessage(topic="demand", value=raw_bytes)

    # Kirim pesan pertama
    res1 = consumer.process_message(msg1)
    assert res1["status"] == "ok"
    assert consumer.stats["processed_ok"] == 1

    # Kirim pesan kedua (duplikat)
    res2 = consumer.process_message(msg2)
    assert res2["status"] == "duplicate"
    assert consumer.stats["duplicates_skipped"] == 1

    # Kedua pesan tetap di-commit agar offset bergeser
    assert len(consumer_mock.committed_messages) == 2

    # Tidak ada pesan salah yang terlempar ke DLQ
    assert len(dlq_mock.dlq_messages) == 0


def test_consumer_routes_late_event_to_dlq(consumer_reliability_env: dict[str, Any]):
    settings = consumer_reliability_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_reliability_env["validator"],
        storage=consumer_reliability_env["storage"],
        http_session=consumer_reliability_env["session"],
    )

    # Event 1: Jam 12:00
    msg1 = MockKafkaMessage(
        topic="demand",
        value=json.dumps(build_demand_event("ID", "2024-01-01T12:00:00Z", 27000.0)).encode("utf-8"),
    )
    res1 = consumer.process_message(msg1)
    assert res1["status"] == "ok"

    # Event 2: Jam 06:00 (Terlambat 360 menit, melebihi limit 180 menit)
    msg2 = MockKafkaMessage(
        topic="demand",
        value=json.dumps(build_demand_event("ID", "2024-01-01T06:00:00Z", 26000.0)).encode("utf-8"),
    )
    res2 = consumer.process_message(msg2)

    assert res2["status"] == "dlq"
    assert res2["reason"] == "too_late"
    assert consumer.stats["late_events"] == 1

    # Terkirim ke DLQ
    assert len(dlq_mock.dlq_messages) == 1
    dlq_evt = json.loads(dlq_mock.dlq_messages[0]["value"].decode("utf-8"))
    assert dlq_evt["data"]["failed_stage"] == "watermark_lateness"
    assert "terlambat" in dlq_evt["data"]["error"].lower()


def test_consumer_inference_retry_integration(consumer_reliability_env: dict[str, Any]):
    settings = consumer_reliability_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()
    session_mock = consumer_reliability_env["session"]

    # Simulasi 2 kali gagal koneksi, ke-3 berhasil
    call_attempts = 0

    def mock_post(*args, **kwargs):
        nonlocal call_attempts
        call_attempts += 1
        if call_attempts < 3:
            raise requests.ConnectionError("Temporary network glitch")
        resp = MagicMock()
        resp.status_code = 200
        return resp

    session_mock.post.side_effect = mock_post

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_reliability_env["validator"],
        storage=consumer_reliability_env["storage"],
        http_session=session_mock,
    )

    msg = MockKafkaMessage(
        topic="demand",
        value=json.dumps(build_demand_event("ID", "2024-01-01T08:00:00Z", 28000.0)).encode("utf-8"),
    )
    res = consumer.process_message(msg)

    assert res["status"] == "ok"
    assert res["forwarded_to_inference"] is True
    assert call_attempts == 3
    assert consumer.stats["retries_attempted"] == 2
