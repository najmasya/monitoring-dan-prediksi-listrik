"""Unit test untuk Replay Engine (Membaca dataset CSV dan JSON)."""
from __future__ import annotations

import json
from pathlib import Path
import pytest

from services.producer.app.replay import (
    STANDARD_FUELS,
    read_replay_records,
    resolve_data_file,
)


def test_resolve_data_file_finds_existing_files():
    csv_path = resolve_data_file("data/sample_electricity_maps.csv")
    assert csv_path.exists()
    assert csv_path.suffix == ".csv"

    json_path = resolve_data_file("data/batch_raw.json")
    assert json_path.exists()
    assert json_path.suffix == ".json"


def test_resolve_data_file_raises_not_found():
    with pytest.raises(FileNotFoundError):
        resolve_data_file("data/non_existent_file.xyz")


def test_read_csv_records():
    records = list(read_replay_records("data/sample_electricity_maps.csv"))
    assert len(records) > 0

    first = records[0]
    assert "datetime" in first
    assert first["zone"] == "ID"
    assert isinstance(first["total_load_mw"], (float, int))
    assert isinstance(first["fuel_mix"], dict)

    # Pastikan semua standard fuels ada di fuel_mix
    for fuel in STANDARD_FUELS:
        assert fuel in first["fuel_mix"]

    assert "storage" in first
    assert "flows" in first
    assert first["source"] == "electricity_maps_csv_replay"


def test_read_json_records():
    # Gunakan batch_raw.json
    gen = read_replay_records("data/batch_raw.json")
    # Ambil 5 record pertama untuk verifikasi cepat
    sample = [next(gen) for _ in range(5)]

    assert len(sample) == 5
    for item in sample:
        assert "datetime" in item
        assert item["zone"] == "ID"
        assert item["total_load_mw"] is not None
        assert isinstance(item["fuel_mix"], dict)
        for fuel in STANDARD_FUELS:
            assert fuel in item["fuel_mix"]
        assert item["source"] == "electricity_maps_batch_replay"
