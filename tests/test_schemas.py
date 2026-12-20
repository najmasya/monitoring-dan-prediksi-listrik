"""Unit tests untuk validasi JSON Schema (Draft-07)."""
from __future__ import annotations

import pytest

from services.producer.app.contract import (
    build_demand_event,
    build_dlq_event,
    build_fuel_generation_event,
    build_generation_event,
)
from services.producer.app.validator import get_validator


@pytest.fixture
def validator():
    return get_validator()


def test_valid_demand_schema(validator) -> None:
    event = build_demand_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        total_load_mw=24500.0,
    )
    ok, err = validator.validate_event("demand", event)
    assert ok is True, f"Validasi gagal: {err}"


def test_demand_with_null_load_is_valid(validator) -> None:
    event = build_demand_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        total_load_mw=None,
    )
    ok, err = validator.validate_event("demand", event)
    assert ok is True, f"Validasi gagal: {err}"


def test_valid_generation_schema(validator) -> None:
    event = build_generation_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        fuel_values={"coal": 16000.0, "gas": 4000.0},
    )
    ok, err = validator.validate_event("generation", event)
    assert ok is True, f"Validasi gagal: {err}"


def test_valid_fuel_generation_schema(validator) -> None:
    event = build_fuel_generation_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        production_values={"coal": 16000.0, "gas": 4000.0, "solar": 0.0, "hydro": None},
        storage_values={"hydro_storage": 0.0, "battery_storage": None},
        flow_values={"net_flow": 100.0},
    )
    ok, err = validator.validate_event("fuel_generation", event)
    assert ok is True, f"Validasi gagal: {err}"


def test_valid_dlq_schema(validator) -> None:
    event = build_dlq_event(
        original_record={"raw": "corrupt"},
        error="Invalid row",
        failed_stage="parse",
        event_time="2024-01-01T00:00:00Z",
        target_topic="demand",
        zone="ID",
    )
    ok, err = validator.validate_event("dlq", event)
    assert ok is True, f"Validasi gagal: {err}"


def test_invalid_envelope_missing_field(validator) -> None:
    event = build_demand_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        total_load_mw=24000.0,
    )
    del event["event_id"]
    ok, err = validator.validate_event("demand", event)
    assert ok is False
    assert "event_id" in err


def test_invalid_payload_wrong_type(validator) -> None:
    event = build_demand_event(
        zone="ID",
        event_time="2024-01-01T00:00:00Z",
        total_load_mw=24000.0,
    )
    event["data"]["total_load_mw"] = "bukan_angka"
    ok, err = validator.validate_event("demand", event)
    assert ok is False
    assert "Payload validation error" in err
