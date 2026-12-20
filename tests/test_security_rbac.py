"""Security RBAC (401/403) and audit logging tests for Serving API & Inference API (F-16)."""
from __future__ import annotations

from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

pytest.importorskip("prometheus_fastapi_instrumentator")

from services.inference_api.app import db as inf_db
from services.inference_api.app import main as inf_main
from services.inference_api.app import predictor as inf_predictor
from services.inference_api.app import security as inf_security
from services.serving_api.app import main as srv_main
from services.serving_api.app import queries as srv_queries
from services.serving_api.app import security as srv_security


@pytest.fixture
def rbac_env(monkeypatch):
    monkeypatch.setenv("API_AUTH_ENABLED", "true")
    monkeypatch.setenv("API_ADMIN_TOKEN", "admin-secret-token")
    monkeypatch.setenv("API_OPERATOR_TOKEN", "operator-secret-token")
    monkeypatch.setenv("API_VIEWER_TOKEN", "viewer-secret-token")
    srv_security.clear_audit_entries()
    inf_security.clear_audit_entries()
    monkeypatch.setattr(srv_queries, "dimensions", lambda: {"zones": ["ID"]})
    monkeypatch.setattr(srv_queries, "lineage", lambda limit=100: [{"source": "minio:lake/gold"}])

    writes = Mock()
    writes.predict.return_value = inf_predictor.Prediction(123.4, "v1", "ok", None, None)
    monkeypatch.setattr(inf_db, "upsert_live_demand", writes.upsert)
    monkeypatch.setattr(inf_predictor, "predict", writes.predict)
    monkeypatch.setattr(inf_db, "insert_prediction", writes.fact)

    return TestClient(srv_main.app), TestClient(inf_main.app)


def test_health_is_public(rbac_env, monkeypatch):
    srv_client, inf_client = rbac_env
    monkeypatch.setattr(srv_main.db, "ping", lambda: True)
    monkeypatch.setattr(inf_db, "ping", lambda: True)
    assert srv_client.get("/health").status_code == 200
    assert inf_client.get("/health").status_code == 200


def test_unauthenticated_returns_401(rbac_env):
    srv_client, inf_client = rbac_env

    r1 = srv_client.get("/dimensions")
    assert r1.status_code == 401
    assert "WWW-Authenticate" in r1.headers

    r2 = srv_client.get("/dimensions", headers={"Authorization": "Bearer wrong-token"})
    assert r2.status_code == 401

    r3 = inf_client.post("/predict", json={"event_id": "e1", "total_load_mw": 100.0, "datetime": "2026-01-01T00:00:00Z"})
    assert r3.status_code == 401


def test_viewer_allowed_read_denied_admin_and_inference_write(rbac_env):
    srv_client, inf_client = rbac_env
    headers = {"Authorization": "Bearer viewer-secret-token"}

    assert srv_client.get("/dimensions", headers=headers).status_code == 200
    assert srv_client.get("/lineage", headers=headers).status_code == 200

    # Viewer cannot access admin endpoints (403)
    assert srv_client.get("/admin/audit", headers=headers).status_code == 403
    assert srv_client.get("/admin/security-status", headers=headers).status_code == 403

    # Viewer cannot invoke inference write endpoint (403)
    r_pred = inf_client.post(
        "/predict",
        headers=headers,
        json={"event_id": "e1", "total_load_mw": 100.0, "datetime": "2026-01-01T00:00:00Z"},
    )
    assert r_pred.status_code == 403


def test_operator_allowed_predict_denied_admin(rbac_env):
    srv_client, inf_client = rbac_env
    headers = {"X-API-Key": "operator-secret-token"}

    r_pred = inf_client.post(
        "/predict",
        headers=headers,
        json={"event_id": "e1", "total_load_mw": 100.0, "datetime": "2026-01-01T00:00:00Z"},
    )
    assert r_pred.status_code == 200

    assert srv_client.get("/admin/audit", headers=headers).status_code == 403
    assert inf_client.get("/admin/audit", headers=headers).status_code == 403


def test_admin_can_read_audit_log_with_recorded_events(rbac_env):
    srv_client, inf_client = rbac_env
    viewer_h = {"Authorization": "Bearer viewer-secret-token"}
    admin_h = {"Authorization": "Bearer admin-secret-token"}

    srv_client.get("/dimensions")  # 401
    srv_client.get("/admin/audit", headers=viewer_h)  # 403
    srv_client.get("/lineage", headers=viewer_h)  # 200 sensitive allowed

    audit_resp = srv_client.get("/admin/audit", headers=admin_h)
    assert audit_resp.status_code == 200
    entries = audit_resp.json()
    outcomes = {(e["path"], e["status_code"], e["outcome"], e["role"]) for e in entries}

    assert ("/dimensions", 401, "unauthenticated", "anonymous") in outcomes
    assert ("/admin/audit", 403, "forbidden", "viewer") in outcomes
    assert ("/lineage", 200, "allowed", "viewer") in outcomes

    status_resp = srv_client.get("/admin/security-status", headers=admin_h)
    assert status_resp.status_code == 200
    assert status_resp.json()["auth_enabled"] is True

    # Also verify inference_api audit endpoint works for admin
    inf_client.post("/predict", json={"event_id": "e1"})  # 401
    inf_audit = inf_client.get("/admin/audit", headers=admin_h)
    assert inf_audit.status_code == 200
    assert any(e["status_code"] == 401 and e["path"] == "/predict" for e in inf_audit.json())
