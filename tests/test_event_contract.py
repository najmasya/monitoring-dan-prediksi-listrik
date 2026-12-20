"""Unit tests untuk Event Contract, builder functions, timestamps, dan null handling."""
from __future__ import annotations

import datetime
import pytest

from services.producer.app.contract import (
    STANDARD_FUEL_SOURCES,
    build_demand_event,
    build_dlq_event,
    build_envelope,
    build_fuel_generation_event,
    build_generation_event,
    generate_event_id,
    normalize_iso8601,
)


class TestEventContractEnvelope:
    def test_mandatory_six_fields_and_stream_type(self) -> None:
        """Memastikan 6 field wajib + stream_type + data ada pada envelope."""
        event = build_envelope(
            topic="demand",
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            data={"test": 123},
            ingest_time="2026-11-16T10:00:00Z",
            payload_version="1.0.0",
            source="electricity_maps_replay",
            stream_type="replay",
        )

        mandatory_fields = [
            "event_id",
            "event_time",
            "ingest_time",
            "payload_version",
            "source",
            "partition_key",
        ]
        for f in mandatory_fields:
            assert f in event, f"Field wajib '{f}' hilang dari envelope"

        assert event["stream_type"] == "replay"
        assert event["partition_key"] == "ID"
        assert event["source"] == "electricity_maps_replay"
        assert event["payload_version"] == "1.0.0"
        assert event["data"] == {"test": 123}

    def test_event_time_different_from_ingest_time(self) -> None:
        """Memastikan event_time (waktu observasi) TIDAK SAMA dengan ingest_time (waktu proses)."""
        obs_time = "2024-01-01T00:00:00Z"
        event = build_demand_event(
            zone="ID",
            event_time=obs_time,
            total_load_mw=24000.0,
        )

        assert event["event_time"] == obs_time
        assert event["ingest_time"] != event["event_time"]
        assert event["ingest_time"].endswith("Z")

    def test_deterministic_event_id(self) -> None:
        """event_id harus unik dan konsisten untuk observasi dan topic yang sama."""
        id1 = generate_event_id("demand", "ID", "2024-01-01T00:00:00Z")
        id2 = generate_event_id("demand", "ID", "2024-01-01T00:00:00Z")
        id_gen = generate_event_id("generation", "ID", "2024-01-01T00:00:00Z")

        assert id1 == id2
        assert id1 != id_gen
        assert id1 == "demand:ID:2024-01-01T00-00-00Z"

    def test_timestamp_normalization(self) -> None:
        """Memastikan normalisasi timestamp ke ISO 8601 UTC dengan 'Z'."""
        assert normalize_iso8601("2024-01-01T00:00:00Z") == "2024-01-01T00:00:00Z"
        assert normalize_iso8601("2024-01-01 00:00:00+00:00") == "2024-01-01T00:00:00Z"

        dt_obj = datetime.datetime(2024, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
        assert normalize_iso8601(dt_obj) == "2024-01-01T00:00:00Z"

        with pytest.raises(ValueError):
            normalize_iso8601("bukan-tanggal-valid")


class TestTopicDemand:
    def test_demand_payload_structure(self) -> None:
        """Topic demand harus menyimpan total_load_mw dalam MW dan zona."""
        event = build_demand_event(
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            total_load_mw=24500.5,
        )
        data = event["data"]
        assert data["zone"] == "ID"
        assert data["datetime"] == "2024-01-01T00:00:00Z"
        assert data["total_load_mw"] == 24500.5
        assert data["unit"] == "MW"
        assert event["partition_key"] == "ID"

    def test_demand_payload_with_null_load(self) -> None:
        """Nilai total_load_mw null harus dipertahankan sebagai None/null."""
        event = build_demand_event(
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            total_load_mw=None,
        )
        assert event["data"]["total_load_mw"] is None


class TestTopicFuelGeneration:
    def test_preserves_null_values_and_separates_storage_and_flows(self) -> None:
        """Pembangkitan per sumber energi: null tetap null, storage & flows terpisah."""
        production_input = {
            "coal": 16500.0,
            "gas": 3800.0,
            "solar": 0.0,
            "hydro": 2900.0,
            "geothermal": 1150.0,
            "biomass": 250.0,
            "wind": 120.0,
            "oil": 350.0,
            "nuclear": None,
            "unknown": None,
        }
        storage_input = {"hydro_storage": -50.0, "battery_storage": 10.0}
        flow_input = {"net_flow": 120.0}

        event = build_fuel_generation_event(
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            production_values=production_input,
            storage_values=storage_input,
            flow_values=flow_input,
        )
        data = event["data"]

        for fuel in STANDARD_FUEL_SOURCES:
            assert fuel in data["production"]

        assert data["production"]["coal"] == 16500.0
        assert data["production"]["nuclear"] is None
        assert data["production"]["unknown"] is None

        assert "hydro_storage" not in data["production"]
        assert data["storage"]["hydro_storage"] == -50.0
        assert data["storage"]["battery_storage"] == 10.0
        assert data["flows"]["net_flow"] == 120.0


class TestTopicGeneration:
    def test_partial_generation_calculation(self) -> None:
        """Jika sebagian sumber energi null, tandai is_partial=True dan dokumentasikan metodenya."""
        fuel_values = {
            "coal": 16000.0,
            "gas": 4000.0,
            "solar": 200.0,
            "hydro": 2500.0,
            "geothermal": 1000.0,
            "biomass": 200.0,
            "wind": 100.0,
            "oil": 300.0,
            "nuclear": None,
            "unknown": None,
        }
        event = build_generation_event(
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            fuel_values=fuel_values,
        )
        data = event["data"]
        expected_sum = 16000.0 + 4000.0 + 200.0 + 2500.0 + 1000.0 + 200.0 + 100.0 + 300.0

        assert data["total_generation_mw"] == expected_sum
        assert data["is_partial"] is True
        assert "nuclear" in data["unavailable_sources"]
        assert "unknown" in data["unavailable_sources"]
        assert "coal" in data["available_sources"]
        assert "sum_of_available_fuel_generation_excluding_storage_and_flows_partial" == data["calculation_method"]

    def test_explicit_total_generation_provided(self) -> None:
        """Jika dataset menyediakan total generation eksplisit, gunakan nilai tersebut."""
        event = build_generation_event(
            zone="ID",
            event_time="2024-01-01T00:00:00Z",
            fuel_values={},
            explicit_total_mw=25000.0,
        )
        data = event["data"]
        assert data["total_generation_mw"] == 25000.0
        assert data["is_partial"] is False
        assert data["calculation_method"] == "reported_explicit_total_generation"


class TestTopicDlq:
    def test_dlq_payload_structure(self) -> None:
        """Topic dlq harus mencatat original_record, error, failed_stage, dan timestamp."""
        raw_row = {"datetime": "bad-date", "zone": "ID"}
        event = build_dlq_event(
            original_record=raw_row,
            error="Format datetime tidak valid",
            failed_stage="parse_datetime",
            event_time="bad-date",
            target_topic="demand",
            zone="ID",
        )
        data = event["data"]
        assert data["original_record"] == raw_row
        assert data["error"] == "Format datetime tidak valid"
        assert data["failed_stage"] == "parse_datetime"
        assert data["target_topic"] == "demand"
        assert event["partition_key"] == "ID"
        assert event["data"]["source"] == "electricity_maps_replay"
