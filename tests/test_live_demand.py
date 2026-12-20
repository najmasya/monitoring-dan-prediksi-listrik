"""Offline HTTP tests and optional integration against a fresh, disposable Postgres."""
from datetime import datetime, timezone
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

pytest.importorskip("prometheus_fastapi_instrumentator")
from services.inference_api.app import db, main, predictor


PAYLOAD = {
    "event_id": "demand:ID:2024-01-02T05-42-00Z",
    "datetime": "2024-01-02T12:42:00+07:00",
    "total_load_mw": 0,
    "zone": "ID",
}


@pytest.fixture
def inference(monkeypatch):
    writes = Mock()
    writes.predict.return_value = predictor.Prediction(0, "fallback", "test", None, None)
    monkeypatch.setattr(db, "upsert_live_demand", writes.upsert)
    monkeypatch.setattr(predictor, "predict", writes.predict)
    monkeypatch.setattr(db, "insert_prediction", writes.fact)
    return TestClient(main.app), writes


def test_commits_observation_before_predicting(inference):
    client, writes = inference
    assert client.post("/predict", json=PAYLOAD).status_code == 200
    assert [call[0] for call in writes.mock_calls] == ["upsert", "predict", "fact"]
    writes.upsert.assert_called_once_with("ID", datetime(2024, 1, 2, 5, 42, tzinfo=timezone.utc), 0)


@pytest.mark.parametrize("invalid_number", ["-1", "NaN", "Infinity", "-Infinity", "1e309"])
def test_invalid_load_cannot_reach_db_or_model(inference, invalid_number):
    client, writes = inference
    response = client.post(
        "/predict", headers={"Content-Type": "application/json"},
        content=f'{{"event_id":"test", "total_load_mw":{invalid_number}}}',
    )
    assert response.status_code == 422
    assert "finite and nonnegative" in response.json()["detail"]
    assert writes.mock_calls == []


def test_invalid_timestamp_cannot_write_live_demand(inference):
    client, writes = inference
    assert client.post("/predict", json={**PAYLOAD, "datetime": "invalid"}).status_code == 422
    assert writes.mock_calls == []


def test_db_failure_is_retryable_and_does_not_predict(inference):
    client, writes = inference
    writes.upsert.side_effect = RuntimeError("DB unavailable")
    assert client.post("/predict", json=PAYLOAD).status_code == 503
    writes.predict.assert_not_called()
    writes.fact.assert_not_called()


def test_missing_load_does_not_create_actual(inference):
    client, writes = inference
    assert client.post("/predict", json={**PAYLOAD, "total_load_mw": None}).status_code == 200
    writes.upsert.assert_not_called()
    writes.predict.assert_called_once()


def test_live_history_survives_batch_republication(monkeypatch):
    dsn = os.getenv("LIVE_DEMAND_TEST_PG_DSN")
    if not dsn:
        pytest.skip("Set LIVE_DEMAND_TEST_PG_DSN to a fresh disposable PostgreSQL 16 database")
    psycopg = pytest.importorskip("psycopg")
    writer_dsn = psycopg.conninfo.make_conninfo(dsn, options="-c role=app_writer")
    monkeypatch.setattr(db, "_conninfo", lambda _: writer_dsn)
    sql_dir = Path(__file__).resolve().parents[1] / "infra" / "postgres" / "serving"
    first_hour = datetime(2024, 1, 2, 5, tzinfo=timezone.utc)
    second_hour = first_hour.replace(hour=6)
    older_hour = first_hour.replace(hour=4)
    # Same statement used by both existing and upgraded Airflow deployments.
    batch_upsert = """
        INSERT INTO serving.demand_hourly (ba, ts_utc, demand_mwh) VALUES (%s, %s, %s)
        ON CONFLICT (ba, ts_utc) DO UPDATE SET demand_mwh = EXCLUDED.demand_mwh
    """
    with psycopg.connect(dsn, autocommit=True) as conn:
        # The real schema grants these roles on fresh databases. Never initialize a used database.
        assert conn.execute("SELECT to_regnamespace('serving')").fetchone() == (None,)
        conn.execute("CREATE ROLE app_writer; CREATE ROLE serving_ro")
        for name in ("02-schema.sql", "03-stream-enhance.sql"):
            conn.execute((sql_dir / name).read_text(encoding="utf-8"))
        conn.execute(batch_upsert, ("ID", first_hour, 77))
        conn.execute(batch_upsert, ("ID", older_hour, 65))
        for _ in range(2):  # Safe to reapply to existing volumes.
            conn.execute((sql_dir / "05-live-demand.sql").read_text(encoding="utf-8"))

    model = Mock()
    model.version = "test-champion"
    model.target_mode = "level"
    model.features = ["lag_1h", "lag_2h", "rolling_mean_24h"]
    model.settings = SimpleNamespace(model_history_hours=220)
    model.raw.predict.return_value = [25.0]
    monkeypatch.setattr(predictor, "get_model", lambda: model)
    client = TestClient(main.app)

    first = {**PAYLOAD, "total_load_mw": 10}
    second = {**PAYLOAD, "event_id": "second", "datetime": "2024-01-02T06:02:00Z", "total_load_mw": 20}
    assert client.post("/predict", json=first).status_code == 200
    with psycopg.connect(dsn) as conn:
        conn.execute("SET ROLE app_writer")
        conn.execute(batch_upsert, ("ID", first_hour, 900))
        conn.execute(batch_upsert, ("ID", older_hour, 0))

    assert client.post("/predict", json=second).status_code == 200
    frame = model.raw.predict.call_args.args[0]
    assert frame.iloc[0].to_dict() == {"lag_1h": 20, "lag_2h": 10, "rolling_mean_24h": 10}

    newer = {**first, "event_id": "newer", "datetime": "2024-01-02T05:55:00Z", "total_load_mw": 12}
    assert client.post("/predict", json=newer).status_code == 200
    assert client.post("/predict", json=first).status_code == 200  # Old replay cannot replace newer actual.
    assert client.post("/predict", json=newer).status_code == 200
    with psycopg.connect(dsn) as conn:
        conn.execute("SET ROLE serving_ro")
        assert conn.execute("SELECT count(*) FROM stream.fact_prediction").fetchone() == (3,)
        assert conn.execute("SELECT ts_utc, demand_mwh FROM serving.demand_hourly ORDER BY ts_utc").fetchall() == [
            (older_hour, 0), (first_hour, 12), (second_hour, 20),
        ]
