from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from services.inference_api.app import predictor


def model(version, features, delta):
    return SimpleNamespace(
        version=version, features=features, target_mode="diff",
        settings=SimpleNamespace(model_history_hours=220),
        is_loaded=lambda: True, raw=Mock(predict=Mock(return_value=[delta])),
    )


@pytest.mark.parametrize("case", ["available", "missing", "storage_error", "score_error", "other_zone"])
def test_weather_prediction_or_demand_fallback(monkeypatch, case):
    monkeypatch.setattr(predictor.db, "load_demand_history", lambda *args, **kwargs: [])
    no_weather = model("baseline", ["lag_1h"], 1)
    with_weather = model("weather", ["lag_1h", predictor.TEMPERATURE_FEATURE], 2)
    lookup = Mock(return_value=None if case == "missing" else 28)
    if case == "storage_error":
        lookup.side_effect = OSError("unavailable")
    if case == "score_error":
        with_weather.raw.predict.side_effect = ValueError("invalid result")
    monkeypatch.setattr(predictor, "get_weather_model", lambda: with_weather)
    monkeypatch.setattr(predictor, "load_temperature", lookup)
    observed = datetime.fromisoformat("2025-01-01T03:15:00+00:00")
    result = predictor.predict({"datetime": observed.isoformat(), "total_load_mw": 100,
                                "zone": "XX" if case == "other_zone" else "ID"}, no_weather)
    assert result.status == "ok"
    if case == "other_zone":
        lookup.assert_not_called()
    else:
        lookup.assert_called_once_with(observed.replace(minute=0) + timedelta(hours=1), observed)
    if case == "available":
        assert (result.model_version, result.value, result.error) == ("weather", 102, None)
        assert with_weather.raw.predict.call_args.args[0].iloc[0].to_dict() == {
            "lag_1h": 100, predictor.TEMPERATURE_FEATURE: 28,
        }
        no_weather.raw.predict.assert_not_called()
    else:
        assert (result.model_version, result.value) == ("baseline", 101)
        assert bool(result.error) == (case != "other_zone")
