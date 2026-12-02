import numpy as np
import pandas as pd
import pytest

from app import config, dataset, features, jobs, mlflow_utils


def hourly_frame(rows=48):
    ts = pd.date_range("2026-01-01", periods=rows, freq="h", tz="UTC")
    return pd.DataFrame(
        {
            "ba": ["ID"] * rows,
            "ts_utc": ts,
            "demand_mwh": np.arange(rows, dtype=float),
        }
    )


def extended_with_future(frame):
    latest_ts = frame["ts_utc"].iloc[-1]
    future = pd.DataFrame(
        {
            "ba": [frame["ba"].iloc[-1]],
            "ts_utc": [latest_ts + pd.Timedelta(hours=1)],
            "demand_mwh": [np.nan],
        }
    )
    extended = pd.concat([frame, future], ignore_index=True)
    return extended, future["ts_utc"].iloc[0]


def test_future_row_lag_uses_previous_hour():
    raw = hourly_frame(48)
    extended, target_ts = extended_with_future(raw)
    prepared = features.build_features(extended)
    row = prepared[prepared["ts_utc"].eq(target_ts)].iloc[0]

    assert row["lag_1h"] == raw["demand_mwh"].iloc[-1]
    assert row["lag_2h"] == raw["demand_mwh"].iloc[-2]
    assert row["lag_24h"] == raw["demand_mwh"].iloc[-24]
    assert row["rolling_mean_24h"] == pytest.approx(raw["demand_mwh"].tail(24).mean())


def test_calendar_features_are_recomputed_from_timestamps():
    frame = hourly_frame(3)
    frame["hour_of_day"] = 99
    frame["day_of_week"] = 99
    frame["is_weekend"] = 99
    frame["month"] = 99

    prepared = features.build_features(frame)

    assert prepared["hour_of_day"].tolist() == frame["ts_utc"].dt.hour.tolist()
    assert prepared["day_of_week"].tolist() == frame["ts_utc"].dt.dayofweek.tolist()
    assert prepared["is_weekend"].tolist() == [0, 0, 0]
    assert prepared.loc[0, "day_of_week"] == 3


def test_training_and_inference_columns_match():
    raw = hourly_frame(200)
    _, columns = features.select_features(features.build_features(raw))

    extended, target_ts = extended_with_future(raw)
    prepared = features.build_features(extended)
    row = prepared[prepared["ts_utc"].eq(target_ts)]

    assert not row.empty
    assert set(columns).issubset(row.columns)
    assert not row[columns].isna().any().any()


def test_validate_inference_features_raises_on_missing_lag():
    row = pd.DataFrame(
        {
            "ba": ["ID"],
            "ts_utc": [pd.Timestamp("2026-01-03T00:00:00Z")],
            "lag_1h": [np.nan],
            "hour_of_day": [0],
        }
    )

    with pytest.raises(ValueError, match="lag_1h"):
        jobs.validate_inference_features(row, ["lag_1h", "hour_of_day"])


def test_check_hourly_continuity_rejects_gap():
    frame = hourly_frame(3)
    frame.loc[2, "ts_utc"] = frame.loc[2, "ts_utc"] + pd.Timedelta(hours=1)
    ordered = frame.sort_values(["ba", "ts_utc"]).reset_index(drop=True)

    with pytest.raises(ValueError, match="Non-contiguous"):
        jobs.check_hourly_continuity(ordered)


def test_should_promote_gates_on_validation_baseline():
    assert not mlflow_utils.should_promote(10.0, None, baseline_mae=8.0)
    assert mlflow_utils.should_promote(7.0, None, baseline_mae=8.0, has_champion=False)


def test_should_promote_compares_champion_only_on_same_window():
    assert not mlflow_utils.should_promote(7.0, 6.0, baseline_mae=None)
    assert mlflow_utils.should_promote(7.0, 6.0, baseline_mae=None, same_window=False)
    assert mlflow_utils.should_promote(5.0, 6.0, baseline_mae=None)


def test_load_dataset_reads_demand_mart_only(monkeypatch):
    calls = []

    def fake_read_parquet(key):
        calls.append(key)
        return pd.DataFrame(
            {
                "ba": ["ID", "ID", "ID"],
                "ts_utc": pd.to_datetime(
                    [
                        "2026-01-01T01:00:00Z",
                        "2026-01-01T00:00:00Z",
                        "2026-01-01T00:00:00Z",
                    ],
                    utc=True,
                ),
                "demand_mwh": [200.0, 100.0, 100.0],
            }
        )

    monkeypatch.setattr(dataset.storage, "read_parquet", fake_read_parquet)
    frame = dataset.load_dataset()

    assert calls == [config.DEMAND_MART_KEY]
    assert len(frame) == 2
    assert frame["demand_mwh"].tolist() == [100.0, 200.0]
