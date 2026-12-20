"""Pengujian Komprehensif Scheduler dan Backfill (Task 8)."""
from __future__ import annotations

import ast
import datetime
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from fastapi.testclient import TestClient
import pytest

from services.batch_ingest.app.backfill import (
    execute_backfill,
    generate_date_chunks,
    parse_date_to_utc,
)
from services.batch_ingest.app.config import Settings
from services.batch_ingest.app.main import app, run_batch_ingestion
from services.batch_ingest.app.scheduler import BatchSchedulerDaemon
from services.batch_ingest.app.storage import RawStorageManager


# -------------------------------------------------------------------------
# 1. Unit Tests Date Chunker Engine
# -------------------------------------------------------------------------

def test_generate_date_chunks_seven_days():
    chunks = generate_date_chunks(
        start_date="2024-01-01",
        end_date="2024-01-14",
        chunk_days=7,
    )
    assert len(chunks) == 2
    c1_start, c1_end = chunks[0]
    c2_start, c2_end = chunks[1]

    assert c1_start.startswith("2024-01-01T00:00:00")
    assert c1_end.startswith("2024-01-07T23:59:59")
    assert c2_start.startswith("2024-01-08T00:00:00")
    assert c2_end.startswith("2024-01-14")


def test_generate_date_chunks_validation_errors():
    with pytest.raises(ValueError, match="lebih besar"):
        generate_date_chunks("2024-01-10", "2024-01-01")

    with pytest.raises(ValueError, match="lebih besar dari 0"):
        generate_date_chunks("2024-01-01", "2024-01-05", chunk_days=0)


def test_execute_backfill_runs_sequential_chunks():
    calls = []

    def mock_runner(dataset, start_date, end_date, batch_id, **kwargs):
        calls.append({
            "dataset": dataset,
            "start": start_date,
            "end": end_date,
            "batch_id": batch_id,
        })
        return {
            "status": "success",
            "batch_id": batch_id,
            "total_rows_ingested": 100,
            "datasets_processed": [dataset],
        }

    res = execute_backfill(
        start_date="2024-01-01",
        end_date="2024-01-07",
        chunk_days=3,
        dataset="demand",
        ingest_runner_fn=mock_runner,
    )

    assert res["status"] == "success"
    assert res["total_chunks"] == 3
    assert res["total_rows_ingested"] == 300
    assert len(calls) == 3


# -------------------------------------------------------------------------
# 2. Rerun & Idempotency Proof
# -------------------------------------------------------------------------

def test_rerun_idempotency_proof(tmp_path: Path):
    """Membuktikan secara matematis bahwa menjalankan batch/backfill ulang pada rentang tanggal yang sama

    menghasilkan checksum SHA-256 yang 100% identik (Idempotent).
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    test_settings = Settings(
        local_raw_dir=str(raw_dir),
        job_runner_token="secret-token-test",
    )

    fixed_time = "2024-01-01T12:00:00Z"
    fixed_batch = "test_rerun_idempotent_batch"

    # Jalankan run pertama
    run1 = run_batch_ingestion(
        dataset="demand",
        start_date="2024-01-01T00:00:00Z",
        end_date="2024-01-02T00:00:00Z",
        batch_id=fixed_batch,
        explicit_ingest_time=fixed_time,
        settings=test_settings,
    )

    # Jalankan run kedua (Rerun persis)
    run2 = run_batch_ingestion(
        dataset="demand",
        start_date="2024-01-01T00:00:00Z",
        end_date="2024-01-02T00:00:00Z",
        batch_id=fixed_batch,
        explicit_ingest_time=fixed_time,
        settings=test_settings,
    )

    cksum1 = run1["results"]["demand"]["checksum_sha256"]
    cksum2 = run2["results"]["demand"]["checksum_sha256"]
    rows1 = run1["results"]["demand"]["row_count"]
    rows2 = run2["results"]["demand"]["row_count"]

    assert cksum1 == cksum2, f"Checksum harus identik saat rerun! ({cksum1} vs {cksum2})"
    assert rows1 == rows2, f"Jumlah baris harus konsisten! ({rows1} vs {rows2})"


# -------------------------------------------------------------------------
# 3. FastAPI Endpoint Tests (/backfill & Token Authentication)
# -------------------------------------------------------------------------

def test_fastapi_backfill_endpoint_unauthorized():
    client = TestClient(app)
    # Tanpa token
    resp = client.post("/backfill", json={"start_date": "2024-01-01", "end_date": "2024-01-03"})
    assert resp.status_code == 401

    # Token salah
    resp = client.post(
        "/backfill",
        json={"start_date": "2024-01-01", "end_date": "2024-01-03"},
        headers={"X-Token": "WRONG_TOKEN"},
    )
    assert resp.status_code == 401


def test_fastapi_backfill_endpoint_success():
    client = TestClient(app)
    token = Settings().job_runner_token

    payload = {
        "dataset": "demand",
        "start_date": "2024-01-01T00:00:00Z",
        "end_date": "2024-01-02T00:00:00Z",
        "chunk_days": 1,
    }
    resp = client.post(
        "/backfill",
        json=payload,
        headers={"X-Token": token},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["operation"] == "backfill"
    assert data["total_chunks"] >= 1
    assert data["status"] == "success"


# -------------------------------------------------------------------------
# 4. Standalone Scheduler Daemon Test
# -------------------------------------------------------------------------

def test_standalone_scheduler_daemon():
    mock_settings = Settings(job_runner_token="test-token")
    daemon = BatchSchedulerDaemon(
        interval_seconds=0.01,
        dataset="demand",
        settings=mock_settings,
    )

    # Jalankan 2 siklus
    completed = daemon.start(max_iterations=2)
    assert completed == 2
    assert daemon.is_running is False


# -------------------------------------------------------------------------
# 5. Airflow DAG Compilation & Structure Test
# -------------------------------------------------------------------------

def test_airflow_dag_syntax_and_structure():
    candidates = [
        Path("airflow/dags/dag_batch_ingestion.py"),
        Path.cwd() / "airflow/dags/dag_batch_ingestion.py",
        Path(__file__).resolve().parents[1] / "airflow/dags/dag_batch_ingestion.py",
    ]
    dag_path = next((p for p in candidates if p.exists()), None)
    assert dag_path is not None, f"File DAG tidak ditemukan di {[str(c) for c in candidates]}"

    content = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(content)
    assert tree is not None

    # Pastikan mendefinisikan dag_id="dag_batch_ingestion" dan retry logic
    assert "dag_batch_ingestion" in content
    assert "@daily" in content
    assert "check_ingest_service_health" in content
    assert "trigger_batch_run" in content
    assert "verify_ingestion_manifest" in content
    assert "retries" in content
    assert "retry_exponential_backoff" in content
    assert 'payload = {"dataset": "all"}' in content
    assert '"start_date": start_str' not in content
    assert '"end_date": end_str' not in content
