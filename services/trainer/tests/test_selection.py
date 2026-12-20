from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from services.trainer.app import jobs, mlflow_utils


class FakeModel:
    def __init__(self, name="histgb"):
        self.name = name

    def fit(self, features, target):
        return self


def candidate(name, val_mae, test_mae, model_bytes=1000, eligible=True):
    return {
        "name": name,
        "algorithm": name,
        "status": "ok",
        "run_id": f"run-{name}",
        "model_uri": f"runs:/run-{name}/model",
        "tags": {"val_start": "2026-01-01", "val_end": "2026-01-02"},
        "metrics": {"val_persistence_mae": 200.0},
        "val_mae": val_mae,
        "test_mae": test_mae,
        "model_bytes": model_bytes,
        "fit_seconds": 0.1,
        "promotion_eligible": eligible,
        "promotion_reasons": [],
    }


def champion(val_mae=100.0, test_mae=100.0):
    return {
        "name": "current_champion",
        "algorithm": "histgb",
        "version": "1",
        "run_id": "champion-run",
        "tags": {"val_start": "2026-01-01", "val_end": "2026-01-02"},
        "metrics": {"val_mae": val_mae, "test_mae": test_mae},
        "val_mae": val_mae,
        "test_mae": test_mae,
    }


def test_select_candidate_requires_minimum_improvement():
    winner, reason = jobs.select_candidate(
        "hourly", [candidate("weak", 99.5, 99.5)], champion(100.0, 100.0)
    )

    assert winner is None
    assert "promotion gate" in reason


def test_select_candidate_prefers_best_val_mae_among_eligible():
    winner, _ = jobs.select_candidate(
        "hourly",
        [
            candidate("good", 80.0, 95.0),
            candidate("better", 85.0, 90.0),
        ],
        champion(100.0, 100.0),
    )

    assert winner["name"] == "good"


def test_select_candidate_ignores_worse_test_mae_when_validation_improves():
    winner, reason = jobs.select_candidate(
        "hourly", [candidate("regressed", 70.0, 105.0)], champion(100.0, 100.0)
    )

    assert winner["name"] == "regressed"
    assert winner["test_mae"] == 105.0
    assert reason == "candidate passed the promotion gate"


def test_select_candidate_uses_validation_mae_for_daily_example():
    gradient_boosting = candidate("gradient_boosting", 569.0, 775.0)
    gradient_boosting["metrics"] = {"val_persistence_mae": 1000.0}
    random_forest = candidate("random_forest", 630.0, 773.0)
    random_forest["metrics"] = {"val_persistence_mae": 1000.0}

    winner, _ = jobs.select_candidate(
        "daily", [gradient_boosting, random_forest], champion(700.0, 800.0)
    )

    assert winner["name"] == "gradient_boosting"


def test_select_candidate_rejects_large_model():
    winner, _ = jobs.select_candidate(
        "hourly", [candidate("huge", 70.0, 90.0, model_bytes=60_000_000)], champion()
    )

    assert winner is None


def test_select_candidate_allows_candidate_when_champion_window_is_older():
    older_champion = champion(395.0, 486.0)
    older_champion["tags"] = {"val_start": "2025-10-01", "val_end": "2025-12-31"}
    newer_candidate = candidate("random_forest", 383.0, 459.0)
    newer_candidate["tags"] = {"val_start": "2026-01-01", "val_end": "2026-03-31"}
    newer_candidate["metrics"] = {"val_persistence_mae": 500.0}

    winner, reason = jobs.select_candidate(
        "hourly", [newer_candidate], older_champion
    )

    assert winner["name"] == "random_forest"
    assert reason == "candidate passed the promotion gate"


def test_champion_train_end_prefers_explicit_tag():
    value, source = jobs.champion_train_end(
        {
            "train_end": "2026-01-01T00:00:00Z",
            "val_start": "2026-01-01T00:00:00Z",
            "val_end": "2026-02-01T00:00:00Z",
            "evaluation": "rolling_origin",
        }
    )

    assert value == pd.Timestamp("2026-01-01T00:00:00Z")
    assert source == "tag"


def test_champion_train_end_infers_val_end_for_rolling_origin():
    value, source = jobs.champion_train_end(
        {
            "val_start": "2026-01-01T00:00:00Z",
            "val_end": "2026-02-01T00:00:00Z",
            "evaluation": "rolling_origin",
        }
    )

    assert value == pd.Timestamp("2026-02-01T00:00:00Z")
    assert source == "inferred_val_end"


def test_champion_train_end_uses_val_start_for_legacy_single_split():
    value, source = jobs.champion_train_end(
        {
            "val_start": "2026-01-01T00:00:00Z",
            "val_end": "2026-02-01T00:00:00Z",
            "evaluation": "single_split",
        }
    )

    assert value == pd.Timestamp("2026-01-01T00:00:00Z")
    assert source == "inferred_val_start"


def test_champion_train_end_returns_unknown_without_training_window():
    value, source = jobs.champion_train_end({})

    assert value is None
    assert source == "unknown"



def test_train_horizon_promotes_best_eligible_candidate(monkeypatch):
    frame = pd.DataFrame({"lag_1h": [1.0], "demand_mwh": [2.0]})
    data = {
        "settings": jobs.horizon_settings("hourly"),
        "columns": ["lag_1h"],
        "train": frame,
        "val": frame,
        "test": frame,
        "raw": frame,
        "model_frame": frame,
    }

    specs = [
        {"name": "histgb_diff", "algorithm": "histgb", "factory": lambda: FakeModel("histgb")},
        {
            "name": "gradient_boosting_diff",
            "algorithm": "gradient_boosting",
            "factory": lambda: FakeModel("gradient_boosting"),
        },
    ]

    monkeypatch.setattr(jobs, "load_horizon_data", lambda horizon: data)
    monkeypatch.setattr(jobs, "candidate_specs", lambda horizon: specs)
    monkeypatch.setattr(jobs, "evaluate_champion", lambda data: champion(100.0, 100.0))
    monkeypatch.setattr(
        jobs,
        "candidate_run_result",
        lambda horizon, spec, model, data, fit_seconds, model_bytes: {
            "tags": {
                "val_start": "2026-01-01",
                "val_end": "2026-01-02",
                "train_end": "2026-01-01T00:00:00Z",
                "train_start": "2025-01-01T00:00:00Z",
            },
            "metrics": {
                "val_mae": 80.0 if spec["algorithm"] == "histgb" else 85.0,
                "test_mae": 95.0 if spec["algorithm"] == "histgb" else 90.0,
                "val_persistence_mae": 200.0,
                "fit_seconds": 0.1,
            },
        },
    )
    logged = []
    registered = []
    selections = []

    def fake_log_candidate(result, experiment=None):
        logged.append(result)
        return f"run-{len(logged)}", f"runs:/run-{len(logged)}/model"

    def fake_register(model_uri, model_name, alias, tags=None):
        registered.append((model_uri, model_name, alias, tags))
        return "7"

    monkeypatch.setattr(jobs.mlflow_utils, "log_candidate", fake_log_candidate)
    monkeypatch.setattr(jobs.mlflow_utils, "register_candidate", fake_register)
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_selection",
        lambda horizon, payload, experiment=None: selections.append(payload),
    )

    result = jobs.train_horizon("hourly")

    assert result["promoted_to_champion"] is True
    assert result["selected_candidate"] == "histgb_diff"
    assert result["model_version"] == "7"
    assert registered[0][2] == jobs.config.HOURLY_MODEL_ALIAS
    assert registered[0][3]["algorithm"] == "histgb"
    assert registered[0][3]["train_end"] == "2026-01-01T00:00:00Z"
    assert selections[0]["promotion_decision"] == "promoted"


def test_train_horizon_keeps_champion_when_no_candidate_passes(monkeypatch):
    frame = pd.DataFrame({"lag_1h": [1.0], "demand_mwh": [2.0]})
    data = {
        "settings": jobs.horizon_settings("hourly"),
        "columns": ["lag_1h"],
        "train": frame,
        "val": frame,
        "test": frame,
        "raw": frame,
        "model_frame": frame,
    }

    monkeypatch.setattr(jobs, "load_horizon_data", lambda horizon: data)
    monkeypatch.setattr(
        jobs,
        "candidate_specs",
        lambda horizon: [
            {"name": "histgb_diff", "algorithm": "histgb", "factory": FakeModel}
        ],
    )
    monkeypatch.setattr(jobs, "evaluate_champion", lambda data: champion(100.0, 100.0))
    monkeypatch.setattr(
        jobs,
        "candidate_run_result",
        lambda horizon, spec, model, data, fit_seconds, model_bytes: {
            "tags": {"val_start": "2026-01-01", "val_end": "2026-01-02"},
                "metrics": {
                    "val_mae": 99.5,
                    "test_mae": 90.0,
                    "val_persistence_mae": 200.0,
                    "fit_seconds": 0.1,
                },
        },
    )
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_candidate",
        lambda result, experiment=None: ("run-1", "runs:/run-1/model"),
    )
    registered = []
    selections = []
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "register_candidate",
        lambda *args, **kwargs: registered.append(args),
    )
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_selection",
        lambda horizon, payload, experiment=None: selections.append(payload),
    )

    result = jobs.train_horizon("hourly")

    assert result["promoted_to_champion"] is False
    assert result["model_version"] == "1"
    assert result["selected_candidate"] is None
    assert registered == []
    assert selections[0]["promotion_decision"] == "kept_champion"

def test_horizon_settings_use_global_promotion_threshold(monkeypatch):
    monkeypatch.setattr(jobs.config, "PROMOTION_MIN_IMPROVEMENT", 0.25)

    for horizon in ("hourly", "daily", "weekly"):
        assert jobs.horizon_settings(horizon)["min_improvement"] == 0.25


def test_evaluate_champion_returns_none_when_alias_is_missing(monkeypatch):
    monkeypatch.setattr(
        jobs.mlflow_utils, "champion_metadata", lambda *args, **kwargs: None
    )

    assert jobs.evaluate_champion({"settings": jobs.horizon_settings("hourly")}) is None


def test_evaluate_champion_fails_closed_when_model_cannot_load(monkeypatch):
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "champion_metadata",
        lambda *args, **kwargs: {
            "version": "3",
            "run_id": "run-3",
            "tags": {},
            "metrics": {},
        },
    )

    def fail_load(*args, **kwargs):
        raise RuntimeError("registry unavailable")

    monkeypatch.setattr(jobs.mlflow_utils, "load_champion", fail_load)

    with pytest.raises(RuntimeError, match="refusing to promote"):
        jobs.evaluate_champion({"settings": jobs.horizon_settings("hourly")})


def test_train_horizon_continues_when_one_candidate_fails(monkeypatch):
    frame = pd.DataFrame({"lag_1h": [1.0], "demand_mwh": [2.0]})
    data = {
        "settings": jobs.horizon_settings("hourly"),
        "columns": ["lag_1h"],
        "train": frame,
        "val": frame,
        "test": frame,
        "raw": frame,
        "model_frame": frame,
    }

    def fail_factory():
        raise ValueError("boom")

    specs = [
        {"name": "histgb_diff", "algorithm": "histgb", "factory": fail_factory},
        {
            "name": "gradient_boosting_diff",
            "algorithm": "gradient_boosting",
            "factory": lambda: FakeModel("gradient_boosting"),
        },
    ]

    monkeypatch.setattr(jobs, "load_horizon_data", lambda horizon: data)
    monkeypatch.setattr(jobs, "candidate_specs", lambda horizon: specs)
    monkeypatch.setattr(jobs, "evaluate_champion", lambda data: champion(100.0, 100.0))
    monkeypatch.setattr(
        jobs,
        "candidate_run_result",
        lambda horizon, spec, model, data, fit_seconds, model_bytes: {
            "tags": {"val_start": "2026-01-01", "val_end": "2026-01-02"},
            "metrics": {
                "val_mae": 80.0,
                "test_mae": 90.0,
                "val_persistence_mae": 200.0,
                "fit_seconds": 0.1,
            },
        },
    )
    failed_runs = []
    selections = []
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_candidate",
        lambda result, experiment=None: ("run-ok", "runs:/run-ok/model"),
    )
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_failed_candidate",
        lambda run_name, tags, params, error, experiment=None: failed_runs.append(
            (run_name, error)
        )
        or "run-failed",
    )
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "register_candidate",
        lambda *args, **kwargs: "8",
    )
    monkeypatch.setattr(
        jobs.mlflow_utils,
        "log_selection",
        lambda horizon, payload, experiment=None: selections.append(payload),
    )

    result = jobs.train_horizon("hourly")

    assert result["promoted_to_champion"] is True
    assert result["selected_candidate"] == "gradient_boosting_diff"
    assert failed_runs[0][0] == "hourly_histgb_diff"
    assert "boom" in failed_runs[0][1]
    assert selections[0]["candidates"][0]["status"] == "error"
    assert selections[0]["candidates"][0]["promotion_eligible"] is False


def test_load_champion_does_not_switch_active_experiment(monkeypatch):
    calls = []
    fake_mlflow = SimpleNamespace(
        set_tracking_uri=lambda uri: calls.append(("tracking", uri)),
        set_experiment=lambda name: calls.append(("experiment", name)),
        pyfunc=SimpleNamespace(load_model=lambda uri: "model"),
    )
    monkeypatch.setattr(mlflow_utils, "mlflow", fake_mlflow)

    assert mlflow_utils.load_champion("model", "alias") == "model"
    assert [kind for kind, _ in calls] == ["tracking"]


def test_resolve_fold_count_reduces_when_data_is_short():
    assert jobs.resolve_fold_count(176, 4, 16, 52) == 4
    assert jobs.resolve_fold_count(100, 4, 16, 52) == 3
    assert jobs.resolve_fold_count(68, 4, 16, 52) == 1
    assert jobs.resolve_fold_count(60, 4, 16, 52) == 0


def test_rolling_origin_folds_supports_single_fold():
    frame = pd.DataFrame(
        {
            "date": pd.date_range("2024-01-01", periods=68, freq="7D", tz="UTC"),
            "value": range(68),
        }
    )

    folds = jobs.rolling_origin_folds(frame, "date", 4, 16, 52)

    assert len(folds) == 1
    assert len(folds[0]["train"]) == 52
    assert len(folds[0]["valid"]) == 16
    assert folds[0]["train_end"] < folds[0]["valid_start"]


def test_rolling_origin_folds_expand_and_are_chronological():
    frame = pd.DataFrame(
        {
            "date": pd.date_range("2024-01-01", periods=176, freq="7D", tz="UTC"),
            "value": range(176),
        }
    )

    folds = jobs.rolling_origin_folds(frame, "date", 4, 16, 52)

    assert len(folds) == 4
    assert len(folds[0]["train"]) == 112
    assert all(len(fold["valid"]) == 16 for fold in folds)
    assert folds[-1]["valid_end"] == frame["date"].max()
    for previous, current in zip(folds, folds[1:]):
        assert previous["train_end"] < current["train_end"]
        assert previous["valid_end"] < current["valid_start"]
        assert len(current["train"]) > len(previous["train"])


def test_weekly_load_horizon_data_uses_rolling_origin(monkeypatch):
    dates = pd.date_range("2021-01-04", periods=260, freq="7D", tz="UTC")
    raw = pd.DataFrame(
        {
            "ba": ["ID"] * 260,
            "date": dates,
            "avg_demand_mw": np.arange(260, dtype=float) + 500.0,
        }
    )
    monkeypatch.setattr(jobs.dataset, "load_weekly_dataset", lambda: raw)

    data = jobs.load_horizon_data("weekly")

    assert data["rolling_origin"] is True
    assert data["evaluation"] == "rolling_origin"
    assert data["cv_folds_used"] == 4
    assert len(data["folds"]) == 4
    assert len(data["final_train"]) == len(data["train"]) + len(data["val"])
    assert data["folds"][-1]["valid_end"] == data["val"]["date"].max()


def test_weekly_load_horizon_data_falls_back_when_too_short(monkeypatch):
    dates = pd.date_range("2021-01-04", periods=100, freq="7D", tz="UTC")
    raw = pd.DataFrame(
        {
            "ba": ["ID"] * 100,
            "date": dates,
            "avg_demand_mw": np.arange(100, dtype=float) + 500.0,
        }
    )
    monkeypatch.setattr(jobs.dataset, "load_weekly_dataset", lambda: raw)

    data = jobs.load_horizon_data("weekly")

    assert data["rolling_origin"] is True
    assert data["evaluation"] == "single_split_fallback"
    assert len(data["folds"]) == 1
    assert data["folds"][0]["train_end"] < data["folds"][0]["valid_start"]
    assert len(data["final_train"]) == len(data["train"]) + len(data["val"])


class ZeroModel:
    def __init__(self, fits):
        self.fits = fits

    def fit(self, features, target):
        self.fits.append(len(features))
        return self

    def predict(self, features):
        return np.zeros(len(features))


def weekly_fold_data():
    settings = jobs.horizon_settings("weekly")
    dates = pd.date_range("2026-01-05", periods=12, freq="7D", tz="UTC")

    def frame(rows, targets):
        return pd.DataFrame(
            {
                "date": dates[:rows],
                "avg_lag_1w": [0.0] * rows,
                "avg_lag_52w": [0.0] * rows,
                "avg_demand_mw": targets,
            }
        )

    train_one = frame(2, [0.0, 0.0])
    valid_one = frame(1, [1.0])
    train_two = frame(3, [0.0, 0.0, 0.0])
    valid_two = frame(1, [3.0])
    final_train = frame(5, [0.0] * 5)
    test = frame(1, [5.0])
    folds = [
        jobs._fold_payload(1, train_one, valid_one, "date"),
        jobs._fold_payload(2, train_two, valid_two, "date"),
    ]
    return {
        "settings": settings,
        "columns": ["avg_lag_1w"],
        "train": train_one,
        "val": valid_one,
        "test": test,
        "folds": folds,
        "final_train": final_train,
        "model_frame": final_train,
        "rolling_origin": True,
        "evaluation": "rolling_origin",
        "cv_folds_requested": 4,
        "cv_folds_used": 2,
    }


def test_evaluate_candidate_folds_refits_on_pre_test_and_mean_metric():
    data = weekly_fold_data()
    fits = []
    spec = {
        "name": "fake",
        "algorithm": "fake",
        "factory": lambda: ZeroModel(fits),
    }

    model, elapsed, model_bytes, combined, fold_evaluations = (
        jobs.evaluate_candidate_folds(spec, data)
    )

    assert isinstance(model, ZeroModel)
    assert elapsed >= 0
    assert model_bytes > 0
    assert fits == [2, 3, 5]
    assert combined["val_mae"] == pytest.approx(2.0)
    assert combined["test_mae"] == pytest.approx(5.0)
    assert len(fold_evaluations) == 2


def test_candidate_result_marks_rolling_origin_and_provenance(monkeypatch):
    data = weekly_fold_data()
    monkeypatch.setattr(jobs.storage, "object_version", lambda key: "v1")
    evaluation = {"val_mae": 2.0, "test_mae": 5.0}
    fold_evaluations = [
        {
            "model": {"n": 1, "mae": 1.0, "rmse": 1.0, "mape": 1.0, "smape": 1.0},
            "baseline": {"n": 1, "mae": 1.0, "rmse": 1.0, "mape": 1.0, "smape": 1.0},
            "persistence": {"n": 1, "mae": 1.0, "rmse": 1.0, "mape": 1.0, "smape": 1.0},
        },
        {
            "model": {"n": 1, "mae": 3.0, "rmse": 3.0, "mape": 3.0, "smape": 3.0},
            "baseline": {"n": 1, "mae": 3.0, "rmse": 3.0, "mape": 3.0, "smape": 3.0},
            "persistence": {"n": 1, "mae": 3.0, "rmse": 3.0, "mape": 3.0, "smape": 3.0},
        },
    ]
    spec = {"name": "fake", "algorithm": "fake", "factory": FakeModel}

    result = jobs.candidate_run_result(
        "weekly",
        spec,
        FakeModel(),
        data,
        0.1,
        100,
        evaluation=evaluation,
        fold_evaluations=fold_evaluations,
    )

    assert result["tags"]["evaluation"] == "rolling_origin"
    assert result["tags"]["target_source"] == jobs.dataset.TARGET_PROVENANCE["source"]
    assert result["tags"]["target_is_estimated"] == "true"
    assert result["tags"]["target_estimation_method"] == "GENERAL_PURPOSE_ZONE_MODEL"
    assert result["tags"]["cv_folds_used"] == "2"
    assert result["tags"]["train_end"] == data["final_train"]["date"].max().isoformat()
    assert len(result["fold_metrics"]) == 2


def test_select_candidate_uses_non_overlapping_folds_for_champion_gate():
    candidate_row = candidate("candidate", 67.0, 100.0)
    candidate_row["metrics"]["val_persistence_mae"] = 1000.0
    candidate_row["fold_metrics"] = [
        {"fold": 1, "valid_start": "2026-01-01", "valid_end": "2026-01-15", "mae": 1.0},
        {"fold": 2, "valid_start": "2026-02-08", "valid_end": "2026-02-22", "mae": 100.0},
    ]
    champion_row = champion(70.0, 100.0)
    champion_row["train_end"] = "2026-02-01"
    champion_row["fold_metrics"] = [
        {"fold": 1, "valid_start": "2026-01-01", "valid_end": "2026-01-15", "mae": 10.0},
        {"fold": 2, "valid_start": "2026-02-08", "valid_end": "2026-02-22", "mae": 100.0},
    ]

    winner, reason = jobs.select_candidate(
        "weekly", [candidate_row], champion_row
    )

    assert winner is None
    assert "promotion gate" in reason
    assert candidate_row["comparison_folds"] == [2]
    assert candidate_row["comparison_val_mae"] == pytest.approx(100.0)
    assert candidate_row["champion_comparison_val_mae"] == pytest.approx(100.0)
    assert candidate_row["champion_val_overlap_risk"] is False


def test_select_candidate_falls_back_when_no_non_overlapping_folds():
    candidate_row = candidate("candidate", 67.0, 100.0)
    candidate_row["metrics"]["val_persistence_mae"] = 1000.0
    candidate_row["fold_metrics"] = [
        {"fold": 1, "valid_start": "2026-01-01", "valid_end": "2026-01-15", "mae": 67.0},
        {"fold": 2, "valid_start": "2026-01-22", "valid_end": "2026-02-05", "mae": 67.0},
    ]
    champion_row = champion(70.0, 100.0)
    champion_row["train_end"] = "2026-03-01"
    champion_row["fold_metrics"] = [
        {"fold": 1, "valid_start": "2026-01-01", "valid_end": "2026-01-15", "mae": 70.0},
        {"fold": 2, "valid_start": "2026-01-22", "valid_end": "2026-02-05", "mae": 70.0},
    ]

    winner, _ = jobs.select_candidate("weekly", [candidate_row], champion_row)

    assert winner["name"] == "candidate"
    assert candidate_row["comparison_folds"] == [1, 2]
    assert candidate_row["comparison_val_mae"] == pytest.approx(67.0)
    assert candidate_row["champion_comparison_val_mae"] == pytest.approx(70.0)
    assert candidate_row["champion_val_overlap_risk"] is True
