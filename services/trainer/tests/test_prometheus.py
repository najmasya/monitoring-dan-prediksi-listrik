import pytest
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families

from services.trainer.app import jobs
from services.trainer.app.main import app


client = TestClient(app)
AUTH = {"X-Token": "test-token"}


def sample_value(name, labels):
    response = client.get("/metrics")
    for family in text_string_to_metric_families(response.text):
        for sample in family.samples:
            if sample.name == name and sample.labels == labels:
                return sample.value
    return 0


def test_metrics_endpoint_exposes_prometheus_content_type():
    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    assert "pipeline_job_runs_total" in response.text


def test_successful_training_records_job_and_promotion_metrics(monkeypatch):
    before_runs = sample_value(
        "pipeline_job_runs_total", {"operation": "hourly_train", "status": "success"}
    )
    before_promotions = sample_value(
        "ml_promotion_total", {"horizon": "hourly", "decision": "promoted"}
    )
    before_failures = sample_value(
        "ml_candidate_failures_total", {"horizon": "hourly"}
    )
    result = {
        "status": "success",
        "horizon": "hourly",
        "promoted_to_champion": True,
        "candidates": [{"status": "ok"}, {"status": "error"}],
    }
    monkeypatch.setattr(jobs, "train_hourly_histgb", lambda: result)

    response = client.post("/hourly-train", headers=AUTH)

    assert response.status_code == 200
    assert sample_value(
        "pipeline_job_runs_total", {"operation": "hourly_train", "status": "success"}
    ) == before_runs + 1
    assert sample_value(
        "ml_promotion_total", {"horizon": "hourly", "decision": "promoted"}
    ) == before_promotions + 1
    assert sample_value(
        "ml_candidate_failures_total", {"horizon": "hourly"}
    ) == before_failures + 1
    assert sample_value(
        "pipeline_job_duration_seconds_count", {"operation": "hourly_train"}
    ) >= 1
    assert sample_value(
        "pipeline_job_last_success_timestamp_seconds", {"operation": "hourly_train"}
    ) > 0


def test_failed_job_records_failure_without_last_success(monkeypatch):
    job = "weekly_forecast"
    before_failures = sample_value(
        "pipeline_job_runs_total", {"operation": job, "status": "failure"}
    )
    before_success = sample_value(
        "pipeline_job_runs_total", {"operation": job, "status": "success"}
    )
    before_last_success = sample_value(
        "pipeline_job_last_success_timestamp_seconds", {"operation": job}
    )
    monkeypatch.setattr(
        jobs, "weekly_forecast", lambda: (_ for _ in ()).throw(RuntimeError("boom"))
    )

    with pytest.raises(RuntimeError, match="boom"):
        client.post("/weekly-forecast", headers=AUTH)

    assert sample_value(
        "pipeline_job_runs_total", {"operation": job, "status": "failure"}
    ) == before_failures + 1
    assert sample_value(
        "pipeline_job_runs_total", {"operation": job, "status": "success"}
    ) == before_success
    assert sample_value(
        "pipeline_job_duration_seconds_count", {"operation": job}
    ) >= 1
    assert sample_value(
        "pipeline_job_last_success_timestamp_seconds", {"operation": job}
    ) == before_last_success
