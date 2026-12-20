"""Unit test untuk Kafka Streaming Producer (Laptop 1 - Node A)."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
import requests

from services.producer.app import producer as producer_module
from services.producer.app.config import Settings
from services.producer.app.producer import StreamProducer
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


def test_producer_run_stream_with_limit(test_settings: Settings, tmp_path: Path, monkeypatch):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)
    heartbeat_path = tmp_path / "healthy"
    monkeypatch.setattr(producer_module, "HEARTBEAT_PATH", heartbeat_path)
    monkeypatch.setenv("LIVE_POLL_INTERVAL_SECONDS", "3600")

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
    assert heartbeat_path.exists()


@pytest.mark.parametrize(
    ("consumption_fields", "expected_load"),
    [
        ({"powerConsumptionTotal": 26500.0}, 26500.0),
        ({"powerConsumptionTotal": 0.0}, 0.0),
        ({"powerConsumptionTotal": None}, None),
        ({}, None),
    ],
    ids=["reported", "zero", "null", "missing"],
)
def test_producer_run_live_stream_from_api(
    test_settings: Settings, monkeypatch, consumption_fields, expected_load,
):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)

    mock_api_data = {
        "zone": "ID",
        "datetime": "2024-03-01T15:00:00.000Z",
        "updatedAt": "2024-03-01T15:35:00.000Z",
        "powerProductionTotal": 25000.0,
        "powerProductionBreakdown": {"coal": 16500.0},
        **consumption_fields,
    }
    mock_resp = Mock()
    mock_resp.json.return_value = mock_api_data
    monkeypatch.setattr(requests, "get", Mock(return_value=mock_resp))

    assert producer.run_live_stream(
        poll_interval_seconds=0.0,
        max_polls=1,
        touch_heartbeat=False,
    ) == 1
    events = {msg["topic"]: json.loads(msg["value"]) for msg in mock_client.messages}
    generation = events.pop(test_settings.topic_generation)
    assert generation["source"] == "electricity_maps_live_api"
    assert generation["stream_type"] == "live_telemetry"
    assert generation["data"]["total_generation_mw"] == 25000.0
    assert events.pop(test_settings.topic_fuel_generation)["data"]["production"]["coal"] == 16500.0
    if expected_load is not None:
        assert events.pop(test_settings.topic_demand)["data"]["total_load_mw"] == expected_load
    assert not events


def test_live_stream_skips_repeated_source_timestamps(test_settings: Settings, monkeypatch):
    mock_client = MockKafkaProducer()
    producer = StreamProducer(settings=test_settings, producer_client=mock_client)
    response = Mock()
    response.json.side_effect = [
        {"datetime": dt, "updatedAt": updated_at, "powerConsumptionTotal": 100.0}
        for dt, updated_at in [
            ("2024-03-01T15:00:00Z", "2024-03-01T15:45:00Z"),
            ("2024-03-01T15:00:00Z", "2024-03-01T15:50:00Z"),
            ("2024-03-01T16:00:00Z", "2024-03-01T16:45:00Z"),
            ("2024-03-01T15:00:00+00:00", "2024-03-01T16:50:00Z"),
        ]
    ]
    get = Mock(return_value=response)
    monkeypatch.setattr(requests, "get", get)

    assert producer.run_live_stream(0, max_polls=4, touch_heartbeat=False) == 2
    assert get.call_count == 4
    assert len(mock_client.messages) == 6


@pytest.mark.parametrize(
    ("configured_interval", "cli_interval", "expected_interval"),
    [(None, None, 60), ("3600", None, 3600), ("3600", "0", 0)],
    ids=["legacy-default", "hourly", "cli-override"],
)
def test_live_cli_poll_cadence_and_heartbeat(
    monkeypatch, configured_interval, cli_interval, expected_interval,
):
    monkeypatch.setenv("INGESTION_MODE", "live")
    monkeypatch.setattr("services.producer.app.config._GLOBAL_SETTINGS", None)
    monkeypatch.delenv("LIVE_POLL_INTERVAL_SECONDS", raising=False)
    if configured_interval is not None:
        monkeypatch.setenv("LIVE_POLL_INTERVAL_SECONDS", configured_interval)
    argv = ["producer", "--limit", "2"]
    if cli_interval is not None:
        argv += ["--interval", cli_interval]
    monkeypatch.setattr("sys.argv", argv)

    elapsed = 0.0
    poll_times = []
    heartbeat_times = []

    def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    def get(*args, **kwargs):
        poll_times.append(elapsed)
        return Mock(json=Mock(return_value={"datetime": "2024-03-01T15:00:00Z"}))

    monkeypatch.setattr(producer_module, "time", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(producer_module, "HEARTBEAT_PATH", SimpleNamespace(
        touch=lambda: heartbeat_times.append(elapsed),
    ))
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(producer_module, "StreamProducer", lambda settings: StreamProducer(
        settings=settings, producer_client=MockKafkaProducer(),
    ))

    producer_module.main()

    assert poll_times == [0, expected_interval]
    assert elapsed == expected_interval
    assert heartbeat_times[0] == 0
    assert heartbeat_times[-1] == expected_interval
    assert max(end - start for start, end in zip(heartbeat_times, heartbeat_times[1:])) <= 60
