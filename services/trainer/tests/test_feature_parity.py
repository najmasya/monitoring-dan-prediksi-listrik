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
    assert not mlflow_utils.should_promote(7.0, 6.0, baseline_mae=None, same_window=False)
    assert mlflow_utils.should_promote(
        7.0, 6.0, baseline_mae=None, same_window=False, allow_window_mismatch=True
    )
    assert mlflow_utils.should_promote(5.0, 6.0, baseline_mae=None)


def test_should_promote_blocks_legacy_champion_on_window_mismatch():
    assert not mlflow_utils.should_promote(
        7.0, None, baseline_mae=8.0, same_window=False
    )
    assert mlflow_utils.should_promote(
        7.0, None, baseline_mae=8.0, same_window=False, allow_window_mismatch=True
    )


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


class FakeModel:
    def predict(self, X):
        return np.zeros(len(X))


def test_batch_inference_writes_accuracy_rows(monkeypatch):
    raw = hourly_frame(200)
    captured = {}

    monkeypatch.setattr(dataset, "load_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")
    monkeypatch.setattr(config, "BATCH_EVAL_HOURS", 5)
    monkeypatch.setattr(
        jobs.storage, "write_parquet", lambda frame, key: captured.__setitem__(key, frame)
    )

    result = jobs.batch_inference()
    output = captured[config.FORECAST_KEY]

    assert result["count"] == 5
    assert result["evaluation_hours"] == 5
    assert result["metrics"]["n"] == 5
    assert output["actual"].notna().all()
    assert output["predicted"].notna().all()
    assert output["abs_error"].notna().all()
    assert output["abs_error"].tolist() == pytest.approx([1.0] * 5)
    assert output["input_record_id"].str.startswith("demand:").all()


def test_hourly_forecast_writes_next_hour_only(monkeypatch):
    raw = hourly_frame(200)
    captured = {}

    monkeypatch.setattr(dataset, "load_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")
    monkeypatch.setattr(
        jobs.storage, "write_parquet", lambda frame, key: captured.__setitem__(key, frame)
    )

    result = jobs.hourly_forecast()
    output = captured[config.HOURLY_FORECAST_KEY]

    assert result["count"] == 1
    assert output["actual"].isna().all()
    assert output["abs_error"].isna().all()
    assert output["predicted"].iloc[0] == pytest.approx(199.0)
    assert output["ts_utc"].iloc[0] == raw["ts_utc"].iloc[-1] + pd.Timedelta(hours=1)


def daily_frame_for(ba, days, start="2026-01-01"):
    dates = pd.date_range(start, periods=days, freq="D", tz="UTC")
    return pd.DataFrame(
        {
            "ba": [ba] * days,
            "date": dates,
            "demand_daily": np.arange(days, dtype=float) + 100.0,
        }
    )


def weekly_frame_for(ba, weeks, start="2026-01-05"):
    dates = pd.date_range(start, periods=weeks, freq="7D", tz="UTC")
    return pd.DataFrame(
        {
            "ba": [ba] * weeks,
            "date": dates,
            "demand_weekly": np.arange(weeks, dtype=float) + 500.0,
        }
    )


def test_daily_forecast_covers_each_ba_with_its_own_target(monkeypatch):
    raw = pd.concat(
        [daily_frame_for("A", 45), daily_frame_for("B", 40)], ignore_index=True
    )
    captured = {}

    monkeypatch.setattr(dataset, "load_daily_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")
    monkeypatch.setattr(
        jobs.storage, "write_parquet", lambda frame, key: captured.__setitem__(key, frame)
    )

    result = jobs.daily_forecast()
    output = captured[config.DAILY_FORECAST_KEY]

    assert result["count"] == 2
    assert set(output["ba"]) == {"A", "B"}
    assert set(output["date"]) == {
        pd.Timestamp("2026-02-15T00:00:00Z"),
        pd.Timestamp("2026-02-10T00:00:00Z"),
    }
    assert output["input_record_id"].str.startswith("demand_daily:").all()
    assert "abs_error" in output.columns
    prediction = output.set_index("ba")["predicted"]
    assert prediction["A"] == pytest.approx(144.0)
    assert prediction["B"] == pytest.approx(139.0)


def test_weekly_forecast_covers_each_ba_and_publishes_expected_schema(monkeypatch):
    raw = pd.concat(
        [weekly_frame_for("A", 60), weekly_frame_for("B", 55)], ignore_index=True
    )
    captured = {}

    monkeypatch.setattr(dataset, "load_weekly_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")
    monkeypatch.setattr(
        jobs.storage, "write_parquet", lambda frame, key: captured.__setitem__(key, frame)
    )

    result = jobs.weekly_forecast()
    output = captured[config.WEEKLY_FORECAST_KEY]

    assert result["count"] == 2
    assert set(output["ba"]) == {"A", "B"}
    assert output["input_record_id"].str.startswith("demand_weekly:").all()
    for column in ("predicted", "predicted_mean_mw", "predicted_total_mwh", "abs_error"):
        assert column in output.columns
    assert output["predicted"].tolist() == pytest.approx(output["predicted_mean_mw"].tolist())
    assert output["predicted_total_mwh"].tolist() == pytest.approx(
        (output["predicted_mean_mw"] * 168.0).tolist()
    )
    prediction = output.set_index("ba")["predicted"]
    assert prediction["A"] == pytest.approx(559.0)
    assert prediction["B"] == pytest.approx(554.0)


def test_daily_forecast_skips_ba_when_recent_history_has_gap(monkeypatch):
    raw = daily_frame_for("A", 45)
    raw.loc[38:43, "demand_daily"] = np.nan

    monkeypatch.setattr(dataset, "load_daily_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")

    def fail_write(*args, **kwargs):
        raise AssertionError("skipped forecast must not write output")

    monkeypatch.setattr(jobs.storage, "write_parquet", fail_write)

    result = jobs.daily_forecast()

    assert result["status"] == "skipped"
    assert result["count"] == 0
    assert result["skipped"][0]["ba"] == "A"


def test_weekly_forecast_skips_ba_when_recent_history_has_gap(monkeypatch):
    raw = weekly_frame_for("A", 60)
    raw.loc[53:58, "demand_weekly"] = np.nan

    monkeypatch.setattr(dataset, "load_weekly_dataset", lambda: raw)
    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", lambda *a, **k: FakeModel())
    monkeypatch.setattr(jobs.mlflow_utils, "champion_version", lambda *a, **k: "v1")

    def fail_write(*args, **kwargs):
        raise AssertionError("skipped forecast must not write output")

    monkeypatch.setattr(jobs.storage, "write_parquet", fail_write)

    result = jobs.weekly_forecast()

    assert result["status"] == "skipped"
    assert result["count"] == 0
    assert result["skipped"][0]["ba"] == "A"
