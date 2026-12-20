import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from services.trainer.app import config, features, jobs, metrics, models
from services.trainer.app import main
from services.trainer.app.main import app

client = TestClient(app)


def sample_frame(rows=60):
    ts = pd.date_range("2026-01-01", periods=rows, freq="h", tz="UTC")
    return pd.DataFrame(
        {
            "ba": ["ID"] * rows,
            "ts_utc": ts,
            "demand_mwh": np.linspace(100.0, 200.0, rows),
        }
    )


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "trainer"}


def test_train_requires_token():
    response = client.post("/train")
    assert response.status_code == 401
    assert "X-Token" in response.json()["detail"]


def test_batch_inference_requires_token():
    response = client.post("/batch-inference")
    assert response.status_code == 401


def test_build_features_adds_missing_columns():
    prepared = features.build_features(sample_frame())
    for column in features.BASE_FEATURES:
        assert column in prepared.columns
    assert prepared.loc[0, "lag_1h"] != prepared.loc[0, "lag_1h"]


def test_select_features_keeps_lag_24h_when_enough_history():
    frame = sample_frame()
    frame["lag_24h"] = frame["demand_mwh"].shift(24)
    frame["lag_168h"] = float("nan")
    prepared = features.build_features(frame)
    model_frame, columns = features.select_features(prepared, min_non_null=5)
    assert "lag_24h" in columns
    assert "lag_168h" not in columns
    assert len(model_frame) > 0


def test_split_is_chronological():
    frame = pd.DataFrame(
        {
            "ts_utc": pd.date_range("2026-01-01", periods=100, freq="h", tz="UTC"),
            "value": range(100),
        }
    )
    train, val, test = jobs.split_data(frame, (0.7, 0.15, 0.15), "ts_utc")
    assert len(train) == 70
    assert len(val) == 15
    assert len(test) == 15
    assert train["ts_utc"].max() < val["ts_utc"].min()
    assert val["ts_utc"].max() < test["ts_utc"].min()


def test_split_data_uses_time_across_bas():
    stamps = pd.date_range("2026-01-01", periods=100, freq="h", tz="UTC")
    frame = pd.concat(
        [
            pd.DataFrame({"ba": ["A"] * 100, "ts_utc": stamps, "value": range(100)}),
            pd.DataFrame({"ba": ["B"] * 100, "ts_utc": stamps, "value": range(100, 200)}),
        ],
        ignore_index=True,
    )
    train, val, test = jobs.split_data(frame, (0.7, 0.15, 0.15), "ts_utc")
    assert train["ts_utc"].max() < val["ts_utc"].min()
    assert val["ts_utc"].max() < test["ts_utc"].min()
    assert set(train["ba"]) == {"A", "B"}
    assert len(train) == 140
    assert len(val) == 30
    assert len(test) == 30


def test_metrics_ignore_invalid_values():
    result = metrics.compute_metrics([100.0, 200.0, np.nan], [110.0, 180.0, 100.0])
    assert result["n"] == 2
    assert result["mae"] == pytest.approx(15.0)
    assert result["rmse"] == pytest.approx(np.sqrt(250))
    assert result["mape"] is not None
    assert result["smape"] is not None


def test_seasonal_naive_uses_requested_lag():
    frame = pd.DataFrame({"lag_1h": [1.0, 2.0], "lag_24h": [3.0, 4.0]})
    np.testing.assert_array_equal(models.seasonal_naive_predict(frame, "lag_24h"), [3.0, 4.0])


def test_token_config_from_env(monkeypatch):
    monkeypatch.setattr(config, "JOB_RUNNER_TOKEN", "secret-token")
    response = client.post("/train", headers={"X-Token": "wrong"})
    assert response.status_code == 401


def test_validate_config_rejects_missing_token(monkeypatch):
    monkeypatch.setattr(config, "JOB_RUNNER_TOKEN", None)
    with pytest.raises(RuntimeError, match="JOB_RUNNER_TOKEN"):
        main._validate_config()


def test_validate_config_rejects_default_token(monkeypatch):
    monkeypatch.setattr(config, "JOB_RUNNER_TOKEN", "change-me")
    with pytest.raises(RuntimeError, match="JOB_RUNNER_TOKEN"):
        main._validate_config()


def test_validate_config_accepts_secret_token(monkeypatch):
    monkeypatch.setattr(config, "JOB_RUNNER_TOKEN", "secret-token")
    main._validate_config()


def test_missing_configured_token_rejects_requests(monkeypatch):
    monkeypatch.setattr(config, "JOB_RUNNER_TOKEN", None)
    response = client.post("/train", headers={"X-Token": "anything"})
    assert response.status_code == 401


def test_daily_endpoints_require_token():
    assert client.post("/daily-train").status_code == 401
    assert client.post("/daily-forecast").status_code == 401


def test_build_daily_model():
    from sklearn.ensemble import HistGradientBoostingRegressor

    assert isinstance(models.build_daily_model(), HistGradientBoostingRegressor)


def test_weekly_and_all_endpoints_require_token():
    for path in (
        "/hourly-train",
        "/hourly-forecast",
        "/weekly-train",
        "/weekly-forecast",
        "/forecast-all",
    ):
        assert client.post(path).status_code == 401


def test_build_weekly_model():
    from sklearn.ensemble import HistGradientBoostingRegressor

    assert isinstance(models.build_weekly_model(), HistGradientBoostingRegressor)


def test_build_hourly_model():
    from sklearn.ensemble import HistGradientBoostingRegressor

    assert isinstance(models.build_hourly_model(), HistGradientBoostingRegressor)


def test_build_candidate_models():
    from sklearn.ensemble import GradientBoostingRegressor, RandomForestRegressor

    assert isinstance(models.build_random_forest(), RandomForestRegressor)
    assert isinstance(models.build_gradient_boosting(), GradientBoostingRegressor)
    assert isinstance(models.build_weekly_gradient_boosting(), GradientBoostingRegressor)


def test_candidate_specs_are_three_ml_models():
    names = [spec["name"] for spec in jobs.candidate_specs("hourly")]

    assert names == ["histgb_diff", "random_forest_diff", "gradient_boosting_diff"]


def test_daily_and_weekly_features_exclude_trend():
    assert "trend" not in features.DAILY_BASE_FEATURES
    assert "trend" not in features.WEEKLY_BASE_FEATURES

    daily = features.build_daily_features(
        pd.DataFrame(
            {
                "ba": ["ID", "ID"],
                "date": pd.date_range("2026-01-01", periods=2, freq="D", tz="UTC"),
                "avg_demand_mw": [100.0, 101.0],
            }
        )
    )
    weekly = features.build_weekly_features(
        pd.DataFrame(
            {
                "ba": ["ID", "ID"],
                "date": pd.date_range("2026-01-05", periods=2, freq="7D", tz="UTC"),
                "avg_demand_mw": [100.0, 101.0],
            }
        )
    )

    assert "trend" not in daily.columns
    assert "trend" not in weekly.columns


def test_period_train_runs_four_independent_targets(monkeypatch):
    calls = []
    monkeypatch.setattr(jobs, "train_horizon", lambda horizon: calls.append(horizon) or horizon)

    daily = jobs.train_daily()
    weekly = jobs.train_weekly()

    assert calls == ["daily_avg", "daily_peak", "weekly_avg", "weekly_peak"]
    assert daily["avg_demand_mw"] == "daily_avg"
    assert daily["peak_demand_mw"] == "daily_peak"
    assert weekly["avg_demand_mw"] == "weekly_avg"
    assert weekly["peak_demand_mw"] == "weekly_peak"
