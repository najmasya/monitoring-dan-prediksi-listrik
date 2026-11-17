"""Pengujian Simulasi Backlog Catch-up, Consumer Restart, dan Replay Idempotency."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
import pytest

from services.consumer.app.config import Settings
from services.consumer.app.consumer import StreamConsumer
from services.consumer.app.contract import build_demand_event
from services.consumer.app.dedup import DeduplicationFilter
from services.consumer.app.storage import StreamStorageManager
from services.consumer.app.validator import SchemaValidator


class PersistentMockBroker:
    """Mock Kafka broker dengan antrean pesan partisi dan penyimpanan offset per consumer group."""

    def __init__(self) -> None:
        self.queue: list[dict[str, Any]] = []
        self.committed_offsets: dict[str, int] = {}  # group_id -> offset

    def produce(self, topic: str, value: bytes, key: bytes = b"ID") -> None:
        self.queue.append({
            "topic": topic,
            "value": value,
            "key": key,
            "offset": len(self.queue),
        })

    def get_consumer(self, group_id: str) -> BrokerConsumerProxy:
        return BrokerConsumerProxy(self, group_id)


class BrokerConsumerProxy:
    def __init__(self, broker: PersistentMockBroker, group_id: str) -> None:
        self.broker = broker
        self.group_id = group_id
        # Mulai dari offset yang telah di-commit (default 0)
        self.current_offset = self.broker.committed_offsets.get(group_id, 0)
        self.closed = False

    def poll(self, timeout: float = 1.0) -> Any:
        if self.current_offset < len(self.broker.queue):
            item = self.broker.queue[self.current_offset]
            self.current_offset += 1

            class BrokerMessage:
                def __init__(self, data: dict[str, Any]):
                    self._data = data

                def topic(self) -> str:
                    return self._data["topic"]

                def value(self) -> bytes:
                    return self._data["value"]

                def key(self) -> bytes:
                    return self._data["key"]

                def offset(self) -> int:
                    return self._data["offset"]

                def error(self) -> Any:
                    return None

            return BrokerMessage(item)
        return None

    def commit(self, message: Any = None, asynchronous: bool = False) -> None:
        if message is not None:
            self.broker.committed_offsets[self.group_id] = message.offset() + 1
        else:
            self.broker.committed_offsets[self.group_id] = self.current_offset

    def close(self) -> None:
        self.closed = True


class MockDLQProducer:
    def __init__(self) -> None:
        self.dlq_messages: list[dict[str, Any]] = []

    def produce(self, topic: str, key: bytes | None = None, value: bytes | None = None) -> None:
        self.dlq_messages.append({"topic": topic, "key": key, "value": value})

    def poll(self, timeout: float = 0.0) -> int:
        return 0

    def flush(self, timeout: float = 5.0) -> int:
        return 0


@pytest.fixture
def test_env(tmp_path: Path):
    storage_dir = tmp_path / "raw_storage"
    storage_dir.mkdir(parents=True, exist_ok=True)
    settings = Settings(
        bootstrap_servers="localhost:9092",
        consumer_group="backlog-test-group",
        local_raw_dir=str(storage_dir),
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
    }


def test_consumer_restart_and_backlog_catch_up(test_env: dict[str, Any]):
    """Simulasi: Producer mengisi antrean backlog saat consumer mati, lalu consumer di-restart dan mengejar seluruh backlog."""
    broker = PersistentMockBroker()
    group_id = test_env["settings"].consumer_group

    # 1. Producer memproduksi 10 pesan ke broker (backlog)
    for i in range(10):
        evt = build_demand_event("ID", f"2024-01-01T{i:02d}:00:00Z", 20000.0 + (i * 100))
        broker.produce("demand", json.dumps(evt).encode("utf-8"))

    assert len(broker.queue) == 10

    # 2. Consumer Generasi 1: Memproses 4 pesan lalu dimatikan mendadak (simulasi restart / failure)
    consumer_proxy_1 = broker.get_consumer(group_id)
    consumer_1 = StreamConsumer(
        settings=test_env["settings"],
        consumer_client=consumer_proxy_1,
        dlq_producer_client=MockDLQProducer(),
        validator=test_env["validator"],
        storage=test_env["storage"],
        http_session=test_env["session"],
    )

    processed_gen1 = consumer_1.run(max_messages=4, poll_timeout=0.01, touch_heartbeat=False)
    assert processed_gen1 == 4
    # Offset yang ter-commit di broker harus tepat 4
    assert broker.committed_offsets[group_id] == 4

    # 3. Consumer Generasi 2 (Setelah Restart):
    # Dihidupkan dengan instance baru, membaca dari offset terakhir (offset 4)
    consumer_proxy_2 = broker.get_consumer(group_id)
    assert consumer_proxy_2.current_offset == 4  # Resume dari posisi yang belum terbaca

    consumer_2 = StreamConsumer(
        settings=test_env["settings"],
        consumer_client=consumer_proxy_2,
        dlq_producer_client=MockDLQProducer(),
        validator=test_env["validator"],
        storage=test_env["storage"],
        http_session=test_env["session"],
    )

    processed_gen2 = consumer_2.run(max_messages=6, poll_timeout=0.01, touch_heartbeat=False)
    assert processed_gen2 == 6
    # Seluruh antrean (10 pesan) sekarang sudah habis terproses
    assert broker.committed_offsets[group_id] == 10
    assert processed_gen1 + processed_gen2 == 10


def test_replay_idempotency_simulation(test_env: dict[str, Any]):
    """Simulasi: Replay data historis yang sama membuktikan deduplikasi dan tidak ada duplikasi data."""
    broker = PersistentMockBroker()
    group_id = test_env["settings"].consumer_group

    # Gunakan shared deduplication filter
    shared_dedup = DeduplicationFilter(capacity=1000)

    # 1. Producer memproduksi 5 pesan gelombang pertama
    events = [
        build_demand_event("ID", f"2024-01-02T{i:02d}:00:00Z", 25000.0 + i)
        for i in range(5)
    ]
    for evt in events:
        broker.produce("demand", json.dumps(evt).encode("utf-8"))

    consumer_proxy = broker.get_consumer(group_id)
    consumer = StreamConsumer(
        settings=test_env["settings"],
        consumer_client=consumer_proxy,
        dlq_producer_client=MockDLQProducer(),
        validator=test_env["validator"],
        storage=test_env["storage"],
        http_session=test_env["session"],
        dedup_filter=shared_dedup,
    )

    count_wave1 = consumer.run(max_messages=5, poll_timeout=0.01, touch_heartbeat=False)
    assert count_wave1 == 5
    assert consumer.stats["processed_ok"] == 5
    assert consumer.stats["duplicates_skipped"] == 0

    # 2. Gelombang Replay: Producer mengirim ulang 5 event yang sama persis
    for evt in events:
        broker.produce("demand", json.dumps(evt).encode("utf-8"))

    # Jalankan consumer lagi untuk memproses gelombang replay
    count_wave2 = consumer.run(max_messages=5, poll_timeout=0.01, touch_heartbeat=False)
    assert count_wave2 == 5
    # Semua 5 event gelombang replay harus terdeteksi sebagai duplicate
    assert consumer.stats["duplicates_skipped"] == 5
    assert consumer.stats["processed_ok"] == 5  # Tidak ada penambahan ok baru
