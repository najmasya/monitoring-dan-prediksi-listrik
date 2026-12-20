import numpy as np
import pandas as pd

from services.trainer.app import benchmark, features

EXPECTED_CANDIDATES = [
    "random_forest_diff",
    "histgb_diff",
    "extra_trees_diff",
    "seasonal_naive",
    "persistence_drift",
]


def test_target_diff_and_inverse():
    frame = pd.DataFrame({"lag_1h": [10.0, 20.0], features.TARGET: [12.0, 19.0]})
    delta = benchmark.target(frame, "diff")
    np.testing.assert_allclose(delta, [2.0, -1.0])
    np.testing.assert_allclose(benchmark.inverse(frame, delta, "diff"), [12.0, 19.0])
    np.testing.assert_allclose(benchmark.target(frame, "level"), [12.0, 19.0])


def test_candidate_names_include_ml_models_and_baselines():
    names = [name for name, _ in benchmark.candidates(["lag_1h"])]
    assert names == EXPECTED_CANDIDATES


def test_candidates_use_production_columns(monkeypatch):
    captured = []

    def fake_sklearn_predictor(factory, columns, mode):
        captured.append(list(columns))
        return lambda train, valid, test: (None, None, 0, 0.0)

    monkeypatch.setattr(benchmark, "sklearn_predictor", fake_sklearn_predictor)
    benchmark.candidates(["lag_1h", "lag_2h"])

    assert len(captured) == 3
    assert all(columns == ["lag_1h", "lag_2h"] for columns in captured)


def test_daily_features_lags_and_selection():
    dates = pd.date_range("2026-01-01", periods=40, freq="D", tz="UTC")
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * 40,
            "date": dates,
            "avg_demand_mw": np.linspace(100.0, 140.0, 40),
        }
    )
    prepared = features.build_daily_features(frame)
    assert prepared.loc[7, "avg_lag_7d"] == prepared.loc[0, "avg_demand_mw"]
    model_frame, columns = features.select_daily_features(prepared)
    assert "avg_lag_1d" in columns
    assert "trend" not in columns
    assert len(model_frame) > 0


def test_daily_benchmark_helpers(monkeypatch):
    monkeypatch.setattr(benchmark, "FREQ", "daily")
    assert benchmark.target_column() == features.DAILY_TARGET
    assert benchmark.lag_column() == "avg_lag_1d"
    assert benchmark.time_column() == "date"
    names = [name for name, _ in benchmark.candidates(["lag_1d", "lag_7d"])]
    assert names == EXPECTED_CANDIDATES


def test_weekly_benchmark_helpers(monkeypatch):
    monkeypatch.setattr(benchmark, "FREQ", "weekly")
    assert benchmark.target_column() == features.WEEKLY_TARGET
    assert benchmark.lag_column() == "avg_lag_1w"
    assert benchmark.time_column() == "date"
    names = [name for name, _ in benchmark.candidates(["lag_1w", "lag_4w"])]
    assert names == EXPECTED_CANDIDATES


def test_hourly_benchmark_uses_training_columns(monkeypatch):
    rows = 200
    stamps = pd.date_range("2026-01-01", periods=rows, freq="h", tz="UTC")
    raw = pd.DataFrame(
        {
            "ba": ["ID"] * rows,
            "ts_utc": stamps,
            "demand_mwh": np.arange(rows, dtype=float),
        }
    )
    monkeypatch.setattr(benchmark.dataset, "load_dataset", lambda: raw)

    frame, columns = benchmark.load_frame()
    expected_frame, expected_columns = features.select_features(features.build_features(raw))

    assert columns == expected_columns
    assert len(frame) == len(expected_frame)
    assert "hour_of_day" in columns
    assert "hour_sin" not in columns


def test_benchmark_split_matches_training():
    stamps = pd.date_range("2026-01-01", periods=100, freq="h", tz="UTC")
    frame = pd.DataFrame({"ba": ["ID"] * 100, "ts_utc": stamps, "value": range(100)})

    folds = benchmark.split_frame(frame)
    assert len(folds) == 1
    _, train, valid, test = folds[0]

    assert len(train) == 70
    assert len(valid) == 15
    assert len(test) == 15
    assert train["ts_utc"].max() < valid["ts_utc"].min()
    assert valid["ts_utc"].max() < test["ts_utc"].min()


def test_evaluate_records_validation_and_test_metrics():
    stamps = pd.date_range("2026-01-01", periods=10, freq="h", tz="UTC")
    frame = pd.DataFrame(
        {"ba": ["ID"] * 10, "ts_utc": stamps, "demand_mwh": np.arange(10, dtype=float)}
    )
    folds = [(1, frame.iloc[:6], frame.iloc[6:8], frame.iloc[8:])]

    def predictor(train, valid, test):
        return (
            valid["demand_mwh"].to_numpy(dtype=float),
            test["demand_mwh"].to_numpy(dtype=float),
            0,
            0.0,
        )

    rows = benchmark.evaluate(predictor, folds)

    assert rows[0]["status"] == "ok"
    assert rows[0]["mae"] == 0.0
    assert rows[0]["test_mae"] == 0.0
    assert rows[0]["test_n"] == 2


def test_summarize_eligible_uses_attempted_folds():
    summary = benchmark.summarize([{"status": "ok"}, {"status": "ok"}])
    assert summary["folds_ok"] == 2
    assert summary["eligible"] == 1

    summary = benchmark.summarize([{"status": "ok"}, {"status": "error: ValueError"}])
    assert summary["folds_ok"] == 1
    assert summary["eligible"] == 0


def test_histgb_factory_uses_training_model_builder(monkeypatch):
    sentinel = object()
    monkeypatch.setattr(benchmark.models, "build_hourly_model", lambda: sentinel)

    assert benchmark.histgb_factory() is sentinel
