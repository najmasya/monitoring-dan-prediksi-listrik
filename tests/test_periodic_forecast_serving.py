from datetime import datetime, timezone

from fastapi.testclient import TestClient

from services.serving_api.app import queries
from services.serving_api.app.main import app


ROW = {
    "horizon": "daily",
    "ba": "ID",
    "period_start_wib": datetime(2026, 12, 19, 0, tzinfo=timezone.utc),
    "period_end_wib": datetime(2026, 12, 20, 0, tzinfo=timezone.utc),
    "predicted_average_mw": 100.0,
    "predicted_total_mwh": 2400.0,
    "predicted_peak_mw": 125.0,
    "avg_model_name": "daily-average",
    "avg_model_version": "4",
    "peak_model_name": "daily-peak",
    "peak_model_version": "2",
    "generated_at": datetime(2026, 12, 18, tzinfo=timezone.utc),
    "status": "success",
}


def test_periodic_query_uses_bound_filters_and_limit(monkeypatch):
    captured = {}

    def query_all(sql, params=()):
        captured.update(sql=sql, params=params)
        return []

    monkeypatch.setattr(queries.db, "query_all", query_all)
    assert queries.periodic_forecasts("weekly", "ID-WEST", 25) == []
    assert "horizon = %s AND ba = %s" in captured["sql"]
    assert "ID-WEST" not in captured["sql"]
    assert captured["params"] == ("weekly", "ID-WEST", 25)


def test_latest_query_returns_one_latest_period_per_horizon_and_ba(monkeypatch):
    captured = {}
    monkeypatch.setattr(
        queries.db,
        "query_all",
        lambda sql, params=(): captured.update(sql=sql, params=params) or [ROW],
    )
    assert queries.latest_periodic_forecasts("daily", None) == [ROW]
    assert "DISTINCT ON (horizon, ba)" in captured["sql"]
    assert "period_start_wib DESC, generated_at DESC" in captured["sql"]
    assert captured["params"] == ["daily"]


def test_periodic_endpoints_are_typed_and_validate_horizon(monkeypatch):
    monkeypatch.setattr(queries, "periodic_forecasts", lambda horizon, ba, limit: [ROW])
    monkeypatch.setattr(queries, "latest_periodic_forecasts", lambda horizon, ba: [ROW])
    with TestClient(app) as client:
        response = client.get("/forecast/periodic?horizon=daily&ba=ID&limit=1")
        assert response.status_code == 200
        assert response.json()[0]["predicted_total_mwh"] == 2400.0
        assert client.get("/forecast/periodic/latest?horizon=weekly").status_code == 200
        assert client.get("/forecast/periodic?horizon=monthly").status_code == 422
