import numpy as np
import pandas as pd
import pytest

from services.trainer.app import dataset, features


def test_hourly_gap_creates_nan_lags():
    timestamps = pd.to_datetime(
        [
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            "2026-01-01T02:00:00Z",
            "2026-01-01T05:00:00Z",
            "2026-01-01T06:00:00Z",
            "2026-01-01T07:00:00Z",
        ],
        utc=True,
    )
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * len(timestamps),
            "ts_utc": timestamps,
            "demand_mwh": np.arange(len(timestamps), dtype=float),
        }
    )

    prepared = features.build_features(frame)
    at_05 = prepared[prepared["ts_utc"].eq(timestamps[3])].iloc[0]
    at_06 = prepared[prepared["ts_utc"].eq(timestamps[4])].iloc[0]
    at_07 = prepared[prepared["ts_utc"].eq(timestamps[5])].iloc[0]

    assert len(prepared) == 8
    assert np.isnan(at_05["lag_1h"])
    assert at_06["lag_1h"] == 3.0
    assert np.isnan(at_06["lag_2h"])
    assert at_07["lag_1h"] == 4.0
    assert at_07["lag_2h"] == 3.0

    model_frame, _ = features.select_features(prepared, min_non_null=1)
    assert timestamps[3] not in set(model_frame["ts_utc"])


def test_daily_loader_keeps_incomplete_days(monkeypatch):
    start = pd.Timestamp("2025-12-31T17:00:00Z")
    rows = []
    for day in range(5):
        hours = 12 if day == 2 else 24
        for hour in range(hours):
            rows.append(
                (
                    start + pd.Timedelta(days=day, hours=hour),
                    float(day * 100 + hour),
                )
            )
    raw = pd.DataFrame(
        {
            "ba": ["ID"] * len(rows),
            "ts_utc": [row[0] for row in rows],
            "demand_mwh": [row[1] for row in rows],
        }
    )
    raw = pd.concat([raw, raw.iloc[[0]]], ignore_index=True)
    monkeypatch.setattr(dataset.storage, "read_parquet", lambda key: raw)

    daily = dataset.load_daily_dataset()

    assert len(daily) == 5
    incomplete_date = start + pd.Timedelta(days=2)
    incomplete_date = incomplete_date.tz_convert(dataset.WIB)
    assert daily.loc[daily["date"].eq(incomplete_date), "avg_demand_mw"].isna().all()
    complete_date = start.tz_convert(dataset.WIB)
    row = daily.loc[daily["date"].eq(complete_date)].iloc[0]
    assert row["avg_demand_mw"] == pytest.approx(11.5)
    assert row["peak_demand_mw"] == 23.0
    assert row["total_energy_mwh"] == pytest.approx(11.5 * 24)


def test_weekly_loader_keeps_incomplete_weeks(monkeypatch):
    start = pd.Timestamp("2026-01-04T17:00:00Z")
    rows = []
    for week in range(3):
        hours = 100 if week == 1 else 168
        for hour in range(hours):
            rows.append(
                (
                    start + pd.Timedelta(weeks=week, hours=hour),
                    float(week * 1000 + hour),
                )
            )
    raw = pd.DataFrame(
        {
            "ba": ["ID"] * len(rows),
            "ts_utc": [row[0] for row in rows],
            "demand_mwh": [row[1] for row in rows],
        }
    )
    monkeypatch.setattr(dataset.storage, "read_parquet", lambda key: raw)

    weekly = dataset.load_weekly_dataset()

    assert len(weekly) == 3
    incomplete_week = start + pd.Timedelta(weeks=1)
    incomplete_week = incomplete_week.tz_convert(dataset.WIB)
    assert weekly.loc[weekly["date"].eq(incomplete_week), "avg_demand_mw"].isna().all()
    complete = weekly.iloc[0]
    assert complete["peak_demand_mw"] == 167.0
    assert complete["total_energy_mwh"] == pytest.approx(83.5 * 168)


def test_daily_features_recompute_existing_lag_columns():
    dates = pd.date_range("2026-01-01", periods=40, freq="D", tz="UTC")
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * len(dates),
            "date": dates,
            "avg_demand_mw": np.arange(len(dates), dtype=float),
        }
    )
    frame["avg_lag_1d"] = 999.0
    frame["avg_rolling_mean_7d"] = 999.0

    prepared = features.build_daily_features(frame)

    assert prepared.loc[1, "avg_lag_1d"] == 0.0
    assert prepared.loc[7, "avg_lag_7d"] == 0.0
    assert prepared.loc[7, "avg_rolling_mean_7d"] == pytest.approx(3.0)


def test_weekly_features_recompute_existing_lag_columns():
    dates = pd.date_range("2026-01-05", periods=60, freq="7D", tz="UTC")
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * len(dates),
            "date": dates,
            "avg_demand_mw": np.arange(len(dates), dtype=float),
        }
    )
    frame["avg_lag_1w"] = 999.0
    frame["avg_rolling_mean_4w"] = 999.0

    prepared = features.build_weekly_features(frame)

    assert prepared.loc[1, "avg_lag_1w"] == 0.0
    assert prepared.loc[4, "avg_lag_4w"] == 0.0
    assert prepared.loc[4, "avg_rolling_mean_4w"] == pytest.approx(1.5)


def test_peak_features_use_peak_history_only():
    dates = pd.date_range("2026-01-01", periods=8, freq="D", tz=dataset.WIB)
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * len(dates),
            "date": dates,
            "avg_demand_mw": np.arange(len(dates), dtype=float),
            "peak_demand_mw": np.arange(len(dates), dtype=float) + 100.0,
        }
    )

    prepared = features.build_daily_features(frame, features.PEAK_TARGET)
    _, columns = features.select_daily_features(prepared, features.PEAK_TARGET)

    assert prepared.loc[1, "peak_lag_1d"] == 100.0
    assert "peak_lag_1d" in columns
    assert "avg_lag_1d" not in columns


def test_load_dataset_rejects_missing_demand_column(monkeypatch):
    raw = pd.DataFrame(
        {
            "ba": ["ID"],
            "ts_utc": [pd.Timestamp("2026-01-01T00:00:00Z")],
        }
    )
    monkeypatch.setattr(dataset.storage, "read_parquet", lambda key: raw)

    with pytest.raises(ValueError, match="demand_mwh"):
        dataset.load_dataset()
