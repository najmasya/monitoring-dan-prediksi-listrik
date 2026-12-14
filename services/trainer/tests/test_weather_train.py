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
        "relative_humidity_2m_coverage": 1.0,
    })
    frame, columns = wt.prepare_frame(demand, weather.iloc[::-1])
    assert frame["ts_utc"].tolist() == [hours[24], hours[27]]
    assert frame[wt.WEATHER_FEATURE].tolist() == [20, 23]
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
        "heat_above_26c": [0.0],
    }))
    monkeypatch.setattr(wt.storage, "read_parquet", read)
    result = wt.load_weather()
    client.get_paginator.assert_called_once_with("list_objects_v2")
    client.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket=wt.config.LAKE_BUCKET, Prefix=wt.GOLD_PREFIX,
    )
    assert [call.args[0] for call in read.call_args_list] == [january, february]
    assert result.columns.tolist() == ["zone", "datetime", wt.TEMPERATURE, wt.COVERAGE]
    assert len(result) == 2


@pytest.mark.parametrize(("argv", "weather_errors", "registered"), [
    ([], (0.0, 0.0), False),
    (["--promote"], (0.0, 0.0), True),
    (["--promote"], (1.0, 0.0), False),  # validation ties the paired baseline
    (["--promote"], (0.0, 2.0), False),  # test loses to the paired baseline
    (["--promote"], (0.0, np.nan), False),  # incomplete test predictions
])
def test_cli_pairs_split_rows_and_guards_registration(monkeypatch, capsys, argv, weather_errors, registered):
    hours = pd.date_range("2024-01-01", periods=12, freq="h", tz="UTC")
    frame = pd.DataFrame({
        "ts_utc": hours, "lag_1h": np.arange(12) * 4, "demand_mwh": np.arange(12) * 4 + 4,
        wt.WEATHER_FEATURE: 25.0,
    })
    fitted = []
    predicted = []

    class Model:
        def fit(self, x, y):
            fitted.append((x.index.tolist(), x.columns.tolist(), y.tolist()))

        def predict(self, x):
            predicted.append(x.index.tolist())
            error = weather_errors[int(x.index[0] >= 9)] if wt.WEATHER_FEATURE in x else 1.0
            return np.full(len(x), 4.0 - error)

    monkeypatch.setattr(wt.config, "TRAIN_SPLIT", (0.5, 0.25, 0.25))
    monkeypatch.setattr(wt.dataset, "load_dataset", lambda: None)
    monkeypatch.setattr(wt, "load_weather", lambda: None)
    monkeypatch.setattr(wt, "prepare_frame", lambda *_: (frame.iloc[::-1], ["lag_1h"]))
    monkeypatch.setattr(wt.models, "build_hourly_model", Model)
    log = Mock(side_effect=[("baseline_run", "baseline_uri"), ("weather_run", "weather_uri")])
    register = Mock(return_value="7")
    monkeypatch.setattr(wt.mlflow_utils, "log_candidate", log)
    monkeypatch.setattr(wt.mlflow_utils, "register_candidate", register)

    wt.main(argv)
    result = json.loads(capsys.readouterr().out)
    assert fitted == [([5, 4, 3, 2, 1, 0], cols, [4] * 6) for cols in (
        ["lag_1h"], ["lag_1h", wt.WEATHER_FEATURE],
    )]
    assert predicted == [[8, 7, 6], [11, 10, 9]] * 2
    assert result["metrics"]["baseline"]["val"]["mae"] == 1.0
    assert result["metrics"]["persistence"]["test"]["mae"] == 4.0
    assert result["promotion_gate_passed"] == (weather_errors == (0.0, 0.0))
    assert result["registered_version"] == ("7" if registered else None)
    assert log.call_count == 2
    baseline, weather = [call.args[0] for call in log.call_args_list]
    assert all(call.kwargs["experiment"] == wt.EXPERIMENT for call in log.call_args_list)
    assert baseline["tags"]["feature_list"] == "lag_1h"
    assert weather["tags"]["feature_list"] == f"lag_1h,{wt.WEATHER_FEATURE}"
    assert weather["tags"]["target_mode"] == "diff"
    assert weather["tags"]["paired_baseline_run_id"] == "baseline_run"
    assert weather["metrics"]["test_persistence_mae"] == 4.0
    if registered:
        register.assert_called_once_with("weather_uri", wt.MODEL_NAME, wt.MODEL_ALIAS, tags=weather["tags"])
    else:
        register.assert_not_called()


def test_gate_rejects_weather_that_beats_histgb_but_not_persistence():
    evaluation = {
        name: {split: {"n": 3, "mae": mae} for split in ("val", "test")}
        for name, mae in [("weather", 2), ("baseline", 3), ("persistence", 1)]
    }
    assert not wt.beats_controls(evaluation, {"val": 3, "test": 3})
