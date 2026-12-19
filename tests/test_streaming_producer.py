"""Unit test untuk Kafka Streaming Producer (Laptop 1 - Node A)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import pytest

from services.producer.app.config import Settings
from services.producer.app.producer import StreamProducer, HEARTBEAT_PATH
from services.producer.app.validator import SchemaValidator


class MockKafkaProducer:
    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []
        self.poll_calls = 0
        self.flushed = False

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        on_delivery: Any = None,
    ) -> None:
        self.messages.append({
            "topic": topic,
            "key": key,
            "value": value,
            "on_delivery": on_delivery,
        })
        if on_delivery:
            # Simulasi delivery callback sukses
            current_len = len(self.messages)
            class MockMsg:
                def topic(self): return topic
                def partition(self): return 0
                def offset(self): return current_len
            on_delivery(None, MockMsg())

    def poll(self, timeout: float = 0.0) -> int:
        self.poll_calls += 1
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed = True
        return 0


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    return Settings(
        bootstrap_servers="localhost:9092",
        topic_demand="test.demand",
        topic_generation="test.generation",
        topic_fuel_generation="test.fuel_generation",
        topic_dlq="test.dlq",
        maps_zone="ID",
        maps_replay_file="data/sample_electricity_maps.csv",
        maps_batch_file="data/sample_electricity_maps.csv",  # Gunakan sample CSV agar cepat di test
        replay_interval_seconds=0.0,
        replay_start_date="",
    )


def test_producer_publish_record_creates_valid_events(test_settings: Settings):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)
    validator = SchemaValidator()

    sample_record = {
        "datetime": "2024-01-01T00:00:00Z",
        "zone": "ID",
        "total_load_mw": 25000.5,
        "fuel_mix": {
            "coal": 16000.0,
            "gas": 4000.0,
            "solar": 0.0,
            "hydro": 3000.0,
            "geothermal": 1000.0,
            "biomass": 200.0,
            "wind": 100.0,
            "oil": 300.0,
            "nuclear": None,
            "unknown": None,
        },
        "storage": {"hydro_storage": 0.0, "battery_storage": 0.0},
        "flows": {"net_flow": 0.0},
        "source": "unit_test",
    }

    res = producer.publish_record(sample_record)

    assert res["datetime"] == "2024-01-01T00:00:00Z"
    assert res["zone"] == "ID"
    assert len(res["produced_event_ids"]) == 3

    # Harus ada 3 pesan di Kafka: demand, generation, fuel_generation
    assert len(mock_client.messages) == 3
    produced_topics = [m["topic"] for m in mock_client.messages]
    assert test_settings.topic_demand in produced_topics
    assert test_settings.topic_generation in produced_topics
    assert test_settings.topic_fuel_generation in produced_topics

    # Validasi key adalah b"ID"
    for m in mock_client.messages:
        assert m["key"] == b"ID"

    # Validasi schema payload setiap event
    for m in mock_client.messages:
        event_dict = json.loads(m["value"].decode("utf-8"))
        topic_name = "demand" if m["topic"] == test_settings.topic_demand else (
            "generation" if m["topic"] == test_settings.topic_generation else "fuel_generation"
        )
        ok, err = validator.validate_event(topic_name, event_dict)
        assert ok is True, f"Validasi schema gagal untuk {topic_name}: {err}"


def test_producer_run_stream_with_limit(test_settings: Settings, tmp_path: Path):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)

    # Jalankan streaming dibatasi 3 record
    count = producer.run_stream(
        max_records=3,
        interval_seconds=0.0,
        file_override="data/sample_electricity_maps.csv",
        touch_heartbeat=True,
    )

    assert count == 3
    # 3 record * 3 event = 9 event Kafka
    assert len(mock_client.messages) == 9
    assert mock_client.flushed is True


def test_producer_run_live_stream_from_api(test_settings: Settings, monkeypatch):
    from unittest.mock import MagicMock

    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)

    # Mock response API Electricity Maps
    mock_api_data = {
        "zone": "ID",
        "datetime": "2024-03-01T15:00:00.000Z",
        "updatedAt": "2024-03-01T15:35:00.000Z",
        "powerConsumptionTotal": 26500.0,
        "powerProductionTotal": 12345.0,
        "powerProductionBreakdown": {
            "coal": 16500.0,
            "gas": 4200.0,
            "hydro": 3100.0,
            "solar": 50.0,
            "wind": 30.0,
            "geothermal": 1100.0,
            "biomass": 220.0,
            "oil": 300.0,
        },
    }

    mock_resp = MagicMock()
    mock_resp.json.return_value = mock_api_data
    mock_resp.raise_for_status.return_value = None

    import requests
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: mock_resp)

    # Uji fetch_live_record
    live_rec = producer.fetch_live_record()
    assert live_rec["source"] == "electricity_maps_live_api"
    assert live_rec["stream_type"] == "live_telemetry"
    assert live_rec["total_load_mw"] == 26500.0

    # Uji run_live_stream 1 kali poll
    published = producer.run_live_stream(
        poll_interval_seconds=0.0,
        max_polls=1,
        touch_heartbeat=False,
    )
    assert published == 1
    # 1 record -> 3 events di Kafka
    assert len(mock_client.messages) == 3


def test_fetch_live_record_preserves_zero_demand_and_requires_demand(test_settings: Settings, monkeypatch):
    from unittest.mock import MagicMock

    import requests

    mock_resp = MagicMock()
    mock_resp.json.return_value = {
        "zone": "ID",
        "datetime": "2024-03-01T15:00:00Z",
        "powerConsumptionTotal": 0.0,
        "powerProductionTotal": 12345.0,
    }
    mock_resp.raise_for_status.return_value = None
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: mock_resp)

    producer = StreamProducer(settings=test_settings, producer_client=MockKafkaProducer())
    assert producer.fetch_live_record()["total_load_mw"] == 0.0

    mock_resp.json.return_value = {
        "zone": "ID",
        "datetime": "2024-03-01T15:00:00Z",
        "powerProductionTotal": 12345.0,
    }
    with pytest.raises(ValueError, match="powerConsumptionTotal"):
        producer.fetch_live_record()


def test_live_stream_retries_same_observation_after_publish_error(test_settings: Settings):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)
    record = {
        "zone": "ID",
        "datetime": "2024-03-01T15:00:00Z",
        "total_load_mw": 26500.0,
        "fuel_mix": {},
        "source": "electricity_maps_live_api",
        "stream_type": "live_telemetry",
    }
    attempts = 0
    publish_record = producer.publish_record

    def fail_once_then_publish(current_record):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("temporary Kafka publish failure")
        return publish_record(current_record)

    producer.fetch_live_record = lambda: record
    producer.publish_record = fail_once_then_publish

    assert producer.run_live_stream(
        poll_interval_seconds=0.0,
        max_polls=2,
        touch_heartbeat=False,
    ) == 1
    assert attempts == 2
