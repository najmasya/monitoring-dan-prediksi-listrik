"""Unit test untuk Kafka Streaming Consumer dan DLQ routing (Laptop 1 - Node A)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
import pytest

from services.consumer.app.config import Settings
from services.consumer.app.consumer import StreamConsumer
from services.consumer.app.contract import build_demand_event
from services.consumer.app.storage import StreamStorageManager
from services.consumer.app.validator import SchemaValidator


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


@pytest.fixture
def consumer_test_env(tmp_path: Path):
    storage_dir = tmp_path / "raw_storage"
    storage_dir.mkdir(parents=True, exist_ok=True)

    settings = Settings(
        bootstrap_servers="localhost:9092",
        topic_demand="demand",
        topic_generation="generation",
        topic_fuel_generation="fuel_generation",
        topic_dlq="dlq",
        consumer_group="test-group",
        local_raw_dir=str(storage_dir),
        inference_url="http://mock-inference-node-d:8000",
    )
    validator = SchemaValidator()
    storage = StreamStorageManager(settings=settings)
    mock_session = MagicMock()
    # Mock successful response from Node D inference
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


def test_consumer_processes_valid_demand_event(consumer_test_env: dict[str, Any]):
    settings = consumer_test_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_test_env["validator"],
        storage=consumer_test_env["storage"],
        http_session=consumer_test_env["session"],
    )

    valid_event = build_demand_event(
        zone="ID",
        event_time="2024-01-01T05:00:00Z",
        total_load_mw=26000.0,
        source="unit_test",
    )
    raw_bytes = json.dumps(valid_event).encode("utf-8")
    msg = MockKafkaMessage(topic="demand", value=raw_bytes)

    res = consumer.process_message(msg)

    assert res is not None
    assert res["status"] == "ok"
    assert res["event_id"] == valid_event["event_id"]
    assert res["forwarded_to_inference"] is True

    # Tidak ada pesan ke DLQ
    assert len(dlq_mock.dlq_messages) == 0

    # Offset harus di-commit
    assert len(consumer_mock.committed_messages) == 1

    # Verifikasi file tersimpan di local raw storage
    saved_path = Path(res["storage"]["local_path"])
    assert saved_path.exists()
    saved_json = json.loads(saved_path.read_text(encoding="utf-8"))
    assert saved_json["event_id"] == valid_event["event_id"]


def test_consumer_routes_corrupt_json_to_dlq(consumer_test_env: dict[str, Any]):
    settings = consumer_test_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_test_env["validator"],
        storage=consumer_test_env["storage"],
        http_session=consumer_test_env["session"],
    )

    corrupt_bytes = b"NOT_A_JSON_PAYLOAD_<<<>>>"
    msg = MockKafkaMessage(topic="demand", value=corrupt_bytes)

    res = consumer.process_message(msg)

    assert res is not None
    assert res["status"] == "dlq"
    assert res["reason"] == "corrupt_json"

    # Harus ada pesan terkirim ke topic DLQ
    assert len(dlq_mock.dlq_messages) == 1
    dlq_msg = dlq_mock.dlq_messages[0]
    assert dlq_msg["topic"] == settings.topic_dlq

    # Validasi bahwa isi pesan DLQ sesuai envelope dlq
    dlq_data = json.loads(dlq_msg["value"].decode("utf-8"))
    assert dlq_data["topic"] == "dlq" if "topic" in dlq_data else True
    assert dlq_data["data"]["failed_stage"] == "deserialization"
    assert "NOT_A_JSON_PAYLOAD" in dlq_data["data"]["original_record"]

    # Offset tetap di-commit agar consumer tidak macet (poison pill handled)
    assert len(consumer_mock.committed_messages) == 1


def test_consumer_routes_invalid_schema_to_dlq(consumer_test_env: dict[str, Any]):
    settings = consumer_test_env["settings"]
    dlq_mock = MockDLQProducer()
    consumer_mock = MockKafkaConsumer()

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_test_env["validator"],
        storage=consumer_test_env["storage"],
        http_session=consumer_test_env["session"],
    )

    # Payload tidak memiliki field wajib event_id dan format data salah
    invalid_event = {
        "event_time": "2024-01-01T00:00:00Z",
        # missing event_id
        "payload_version": "1.0.0",
        "source": "test",
        "partition_key": "ID",
        "data": {
            "total_load_mw": "STRING_NOT_NUMBER",  # salah tipe data
        },
    }
    raw_bytes = json.dumps(invalid_event).encode("utf-8")
    msg = MockKafkaMessage(topic="demand", value=raw_bytes)

    res = consumer.process_message(msg)

    assert res is not None
    assert res["status"] == "dlq"
    assert res["reason"] == "schema_validation_error"

    # Terkirim ke DLQ
    assert len(dlq_mock.dlq_messages) == 1
    dlq_msg = dlq_mock.dlq_messages[0]
    dlq_data = json.loads(dlq_msg["value"].decode("utf-8"))
    assert dlq_data["data"]["failed_stage"] == "schema_validation"

    # Offset di-commit
    assert len(consumer_mock.committed_messages) == 1


def test_consumer_run_loop_with_limit(consumer_test_env: dict[str, Any]):
    settings = consumer_test_env["settings"]
    dlq_mock = MockDLQProducer()

    valid_event_1 = build_demand_event("ID", "2024-01-01T01:00:00Z", 24000.0)
    valid_event_2 = build_demand_event("ID", "2024-01-01T02:00:00Z", 24500.0)

    messages = [
        MockKafkaMessage("demand", json.dumps(valid_event_1).encode("utf-8")),
        MockKafkaMessage("demand", json.dumps(valid_event_2).encode("utf-8")),
    ]
    consumer_mock = MockKafkaConsumer(messages)

    consumer = StreamConsumer(
        settings=settings,
        consumer_client=consumer_mock,
        dlq_producer_client=dlq_mock,
        validator=consumer_test_env["validator"],
        storage=consumer_test_env["storage"],
        http_session=consumer_test_env["session"],
    )

    total_processed = consumer.run(max_messages=2, poll_timeout=0.1, touch_heartbeat=True)

    assert total_processed == 2
    assert len(consumer_mock.committed_messages) == 2
    assert consumer_mock.closed is True
