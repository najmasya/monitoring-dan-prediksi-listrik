from datetime import date, datetime, timedelta, timezone
from importlib import import_module
from pathlib import Path

import pytest


@pytest.fixture
def gold(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
    return import_module("utils.weather_demand_gold")


def test_gold_uses_exact_previous_hours_and_not_target_load(gold):
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    rows = [{
        "datetime": start - timedelta(hours=offset), "zone": "ID",
        "total_load_mw": float(offset) if offset else 999.0,
        "temperature_2m": 28.5 if not offset else None,
        "temperature_2m_coverage": 0.85,
    } for offset in [*range(25), 168]]
    table = gold.build_features(rows, start, start + timedelta(days=1), {date(2024, 1, 1)})
    [result] = table.to_pylist()
    assert result["total_load_mw"] == 999.0
    assert [result[f"lag_{lag}h"] for lag in (1, 24, 168)] == [1.0, 24.0, 168.0]
    assert result["rolling_mean_24h"] == 12.5
    assert result["heat_above_26c"] == 2.5
    assert result["temperature_2m_coverage"] == 0.85
    assert result["hour_wib"] == 7
    assert result["is_national_holiday"] is True
    assert table.schema.metadata[b"feature_use"] == b"retrospective_analysis"


def test_missing_hour_is_not_substituted_with_previous_row(gold):
    stamp = datetime(2023, 12, 31, 17, tzinfo=timezone.utc)
    row = {"datetime": stamp, "zone": "ID", "total_load_mw": 123.0, "temperature_2m": None}
    earlier = {**row, "datetime": stamp - timedelta(hours=2)}
    [result] = gold.build_features([earlier, row], stamp, stamp + timedelta(hours=1), {date(2024, 1, 1)}).to_pylist()
    assert result["lag_1h"] is None
    assert result["rolling_mean_24h"] is None
    assert result["heat_above_26c"] is None
    assert result["date_wib"] == date(2024, 1, 1)
    assert result["hour_wib"] == 0
    assert result["is_weekend"] is False
    with pytest.raises(ValueError, match="Duplicate"):
        gold.build_features([row, row], stamp, stamp + timedelta(hours=1), set())
