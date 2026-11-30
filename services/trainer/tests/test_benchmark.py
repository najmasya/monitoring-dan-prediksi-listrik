import numpy as np
import pandas as pd

from app import benchmark, features


def test_mask_gaps_invalidates_lags_after_gap():
    frame = pd.DataFrame(
        {
            "ba": ["ID", "ID", "ID"],
            "ts_utc": pd.to_datetime(
                [
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T01:00:00Z",
                    "2026-01-05T01:00:00Z",
                ],
                utc=True,
            ),
            "lag_1h": [np.nan, 1.0, 2.0],
            "lag_24h": [np.nan, 2.0, 3.0],
        }
    )
    result = benchmark.mask_gaps(frame)
    assert np.isnan(result.loc[2, "lag_1h"])
    assert np.isnan(result.loc[2, "lag_24h"])
    assert result.loc[1, "lag_1h"] == 1.0


def test_target_diff_and_inverse():
    frame = pd.DataFrame({"lag_1h": [10.0, 20.0], features.TARGET: [12.0, 19.0]})
    delta = benchmark.target(frame, "diff")
    np.testing.assert_allclose(delta, [2.0, -1.0])
    np.testing.assert_allclose(benchmark.inverse(frame, delta, "diff"), [12.0, 19.0])
    np.testing.assert_allclose(benchmark.target(frame, "level"), [12.0, 19.0])


def test_candidate_names_include_baselines_and_models():
    names = [name for name, _ in benchmark.candidates(["lag_1h"])]
    expected = ["seasonal_naive", "persistence_drift", "histgb_diff"]
    assert names == expected


def test_daily_features_lags_and_selection():
    dates = pd.date_range("2026-01-01", periods=40, freq="D", tz="UTC")
    frame = pd.DataFrame(
        {
            "ba": ["ID"] * 40,
            "date": dates,
            "demand_daily": np.linspace(100.0, 140.0, 40),
        }
    )
    prepared = features.build_daily_features(frame)
    assert prepared.loc[7, "lag_7d"] == prepared.loc[0, "demand_daily"]
    model_frame, columns = features.select_daily_features(prepared)
    assert "lag_1d" in columns
    assert "trend" in columns
    assert len(model_frame) > 0


def test_daily_benchmark_helpers(monkeypatch):
    monkeypatch.setattr(benchmark, "FREQ", "daily")
    assert benchmark.target_column() == features.DAILY_TARGET
    assert benchmark.lag_column() == "lag_1d"
    assert benchmark.time_column() == "date"
    assert benchmark.validation_length() == benchmark.VALIDATION_DAYS
    names = [name for name, _ in benchmark.candidates(["lag_1d", "lag_7d"])]
    assert names == ["seasonal_naive", "persistence_drift", "histgb_diff"]


def test_weekly_benchmark_helpers(monkeypatch):
    monkeypatch.setattr(benchmark, "FREQ", "weekly")
    assert benchmark.target_column() == features.WEEKLY_TARGET
    assert benchmark.lag_column() == "lag_1w"
    assert benchmark.validation_length() == benchmark.VALIDATION_WEEKS
    names = [name for name, _ in benchmark.candidates(["lag_1w", "lag_4w"])]
    assert names == ["seasonal_naive", "persistence_drift", "histgb_diff"]
