import json
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest

from app import weather_train as wt


def test_exact_id_weather_lag_across_month_boundary():
    hours = pd.date_range("2024-01-31", periods=48, freq="h", tz="UTC")
    demand = pd.DataFrame({"ba": "ID", "ts_utc": hours, "demand_mwh": np.arange(48)})
    weather = pd.DataFrame({
        "zone": ["ID", "MY", "ID", "ID", "ID", "ID", "ID"],
        "datetime": hours[[0, 1, 2, 3, 4, 5, 24]].tz_convert("Asia/Jakarta"),
        "temperature_2m": [20, 99, 22, 23, float("nan"), 25, 88],
        "temperature_2m_coverage": [0.8, 1, 0.79, 0.9, 1, None, 0.1],
        "relative_humidity_2m": [70, 99, 72, 73, 74, 75, 76],
        "relative_humidity_2m_coverage": 1.0,
        "precipitation": [0, 9, 0.2, 0.3, 0.4, 0.5, 0.6],
        "precipitation_coverage": 1.0,
    })
    frame, columns = wt.prepare_frame(demand, weather.iloc[::-1])
    assert frame["ts_utc"].tolist() == [hours[24], hours[27]]
    assert frame[wt.WEATHER_FEATURE].tolist() == [20, 23]
    assert frame[wt.WEATHER_FEATURES["relative_humidity_2m"]].tolist() == [70, 73]
    assert frame[wt.WEATHER_FEATURES["precipitation"]].tolist() == [0, 0.3]
    assert frame["lag_1h"].tolist() == [23, 26]
    assert set(columns) == set(wt.features.BASE_FEATURES + ["lag_24h"])


def test_weather_loader_reads_only_monthly_gold_partitions(monkeypatch):
    january = wt.GOLD_PREFIX + "month=2024-01/data.parquet"
    february = wt.GOLD_PREFIX + "month=2024-02/data.parquet"
    client = Mock()
    client.get_paginator.return_value.paginate.return_value = [
        {"Contents": [{"Key": february}, {"Key": wt.GOLD_PREFIX + "_SUCCESS"}]},
        {"Contents": [{"Key": january}]},
    ]
    monkeypatch.setattr(wt.storage, "get_client", lambda: client)
    read = Mock(return_value=pd.DataFrame({
        "zone": ["ID"], "datetime": [pd.Timestamp("2024-01-01", tz="UTC")],
        "temperature_2m": [25.0], "temperature_2m_coverage": [0.85],
        "relative_humidity_2m": [75.0], "relative_humidity_2m_coverage": [0.9],
        "precipitation": [1.0], "precipitation_coverage": [1.0],
        "heat_above_26c": [0.0],
    }))
    monkeypatch.setattr(wt.storage, "read_parquet", read)
    result = wt.load_weather()
    client.get_paginator.assert_called_once_with("list_objects_v2")
    client.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket=wt.config.LAKE_BUCKET, Prefix=wt.GOLD_PREFIX,
    )
    assert [call.args[0] for call in read.call_args_list] == [january, february]
    assert result.columns.tolist() == [
        "zone", "datetime", "temperature_2m", "temperature_2m_coverage",
        "relative_humidity_2m", "relative_humidity_2m_coverage",
        "precipitation", "precipitation_coverage",
    ]
    assert len(result) == 2


@pytest.mark.parametrize(("argv", "winning_features", "registered"), [
    ([], (wt.WEATHER_FEATURE,), False),
    (["--promote"], (wt.WEATHER_FEATURE,), True),
    (["--promote"], (wt.WEATHER_FEATURE, wt.WEATHER_FEATURES["relative_humidity_2m"]), True),
    (["--promote"], (wt.WEATHER_FEATURES["precipitation"],), False),
])
def test_cli_runs_full_ablation_and_guards_registration(monkeypatch, capsys, argv, winning_features, registered):
    hours = pd.date_range("2024-01-01", periods=12, freq="h", tz="UTC")
    frame = pd.DataFrame({
        "ts_utc": hours, "lag_1h": np.arange(12) * 4, "demand_mwh": np.arange(12) * 4 + 4,
        **{feature: 25.0 for feature in wt.WEATHER_FEATURES.values()},
    })
    fitted = []
    predicted = []

    class Model:
        def fit(self, x, y):
            self.columns = x.columns.tolist()
            fitted.append((x.index.tolist(), x.columns.tolist(), y.tolist()))

        def predict(self, x):
            predicted.append(x.index.tolist())
            weather = [column for column in self.columns if column in wt.WEATHER_FEATURES.values()]
            error = 0.0 if weather == list(winning_features) else (1.0 if not weather else 0.5 + len(weather) / 10)
            return np.full(len(x), 4.0 - error)

    monkeypatch.setattr(wt.config, "TRAIN_SPLIT", (0.5, 0.25, 0.25))
    monkeypatch.setattr(wt.dataset, "load_dataset", lambda: None)
    monkeypatch.setattr(wt, "load_weather", lambda: None)
    monkeypatch.setattr(wt, "prepare_frame", lambda *_: (frame.iloc[::-1], ["lag_1h"]))
    monkeypatch.setattr(wt.models, "build_hourly_model", Model)
    log = Mock(side_effect=lambda spec, **_: (f"{spec['run_name']}_run", f"{spec['run_name']}_uri"))
    register = Mock(return_value="7")
    monkeypatch.setattr(wt.mlflow_utils, "log_candidate", log)
    monkeypatch.setattr(wt.mlflow_utils, "register_candidate", register)

    wt.main(argv)
    result = json.loads(capsys.readouterr().out)
    assert len(fitted) == 8
    assert all(index == [5, 4, 3, 2, 1, 0] and target == [4] * 6 for index, _, target in fitted)
    assert predicted == [[8, 7, 6], [11, 10, 9]] * 8
    assert result["metrics"]["baseline"]["val"]["mae"] == 1.0
    assert result["metrics"]["persistence"]["test"]["mae"] == 4.0
    expected_winner = next(
        name for name, columns in wt.candidate_features(["lag_1h"]).items()
        if columns == ["lag_1h", *winning_features]
    )
    assert result["winner"] == expected_winner
    assert result["promotion_gate_passed"]
    assert result["promotion_live_compatible"] == (set(winning_features) <= wt.LIVE_WEATHER_FEATURES)
    assert result["registered_version"] == ("7" if registered else None)
    assert log.call_count == 8
    baseline = log.call_args_list[0].args[0]
    winner = next(call.args[0] for call in log.call_args_list if call.args[0]["tags"].get("ablation_winner") == "true")
    assert all(call.kwargs["experiment"] == wt.EXPERIMENT for call in log.call_args_list)
    assert baseline["tags"]["feature_list"] == "lag_1h"
    assert winner["tags"]["feature_list"] == ",".join(("lag_1h", *winning_features))
    assert winner["tags"]["target_mode"] == "diff"
    assert winner["tags"]["paired_baseline_run_id"] == "histgb_diff_baseline_run"
    assert winner["metrics"]["test_persistence_mae"] == 4.0
    if registered:
        register.assert_called_once_with(
            f"histgb_diff_{expected_winner}_uri", wt.MODEL_NAME, wt.MODEL_ALIAS, tags=winner["tags"],
        )
    else:
        register.assert_not_called()


def test_gate_rejects_weather_that_beats_histgb_but_not_persistence():
    evaluation = {
        name: {split: {"n": 3, "mae": mae} for split in ("val", "test")}
        for name, mae in [("temperature", 2), ("baseline", 3), ("persistence", 1)]
    }
    assert not wt.beats_controls(evaluation, {"val": 3, "test": 3}, "temperature")
