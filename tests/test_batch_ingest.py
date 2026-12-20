"""Unit tests untuk Batch Ingestion Service, Auth, Metadata Manifest, dan Idempotensi."""
from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from services.batch_ingest.app.config import get_settings
from services.batch_ingest.app.main import app, run_batch_ingestion

client = TestClient(app)


def test_health_check() -> None:
    """Endpoint /health harus mengembalikan 200 OK."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "batch_ingest"}


def test_run_unauthorized_without_token() -> None:
    """Request POST /run tanpa header X-Token harus ditolak dengan status 401."""
    response = client.post("/run", json={"dataset": "demand"})
    assert response.status_code == 401
    assert "X-Token" in response.json()["detail"]


def test_run_unauthorized_with_wrong_token() -> None:
    """Request POST /run dengan token salah harus ditolak dengan status 401."""
    response = client.post(
        "/run",
        headers={"X-Token": "wrong-secret-token"},
        json={"dataset": "demand"},
    )
    assert response.status_code == 401


def test_run_batch_success_with_valid_token() -> None:
    """Request POST /run dengan token valid harus memproses data dan menghasilkan manifest lengkap."""
    settings = get_settings()
    response = client.post(
        "/run",
        headers={"X-Token": settings.job_runner_token},
        json={"dataset": "demand", "start_date": "2024-01-01T00:00:00.000Z", "end_date": "2024-01-02T00:00:00.000Z"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "success"
    assert "demand" in data["results"]

    manifest = data["results"]["demand"]
    # Verifikasi 5 elemen wajib kontrak batch
    assert "batch_id" in manifest
    assert manifest["source"] == "electricity_maps"
    assert "ingest_time" in manifest
    assert "row_count" in manifest
    assert "checksum_sha256" in manifest
    assert manifest["row_count"] > 0
    assert len(manifest["checksum_sha256"]) == 64  # Valid SHA-256 string length


def test_batch_idempotency_proof() -> None:
    """Membuktikan Idempotensi: 2 kali run dengan input sama menghasilkan checksum & row_count identik."""
    fixed_batch_id = "idempotency_verify_run"
    fixed_ingest_time = "2026-11-16T10:00:00Z"
    start = "2024-01-01T00:00:00.000Z"
    end = "2024-01-05T00:00:00.000Z"

    # Run 1
    run_1 = run_batch_ingestion(
        dataset="demand",
        start_date=start,
        end_date=end,
        batch_id=fixed_batch_id,
        explicit_ingest_time=fixed_ingest_time,
    )

    # Run 2
    run_2 = run_batch_ingestion(
        dataset="demand",
        start_date=start,
        end_date=end,
        batch_id=fixed_batch_id,
        explicit_ingest_time=fixed_ingest_time,
    )

    m1 = run_1["results"]["demand"]
    m2 = run_2["results"]["demand"]

    # Bukti kesamaan mutlak (Idempotensi)
    assert m1["row_count"] == m2["row_count"], "Row count tidak konsisten!"
    assert m1["checksum_sha256"] == m2["checksum_sha256"], "Checksum SHA-256 berbeda pada run kedua!"
    assert m1["batch_id"] == m2["batch_id"]
    assert m1["ingest_time"] == m2["ingest_time"]


def test_batch_all_writes_node_b_compatible_parquet(tmp_path: Path) -> None:
    """Dataset 'all' harus menghasilkan Bronze Parquet datar yang kompatibel dengan silver.py Node B."""
    import duckdb
    import pandas as pd
    from services.batch_ingest.app.config import Settings

    test_settings = Settings(
        local_raw_dir=str(tmp_path / "raw"),
        minio_endpoint="http://127.0.0.1:19999",
    )
    res = run_batch_ingestion(
        dataset="all",
        start_date="2024-01-01T00:00:00.000Z",
        end_date="2024-01-01T23:59:59.999Z",
        batch_id="parquet_compat_check",
        explicit_ingest_time="2026-11-16T10:00:00Z",
        settings=test_settings,
    )

    parquet_meta = res["parquet"]
    assert parquet_meta["row_count"] == 24
    assert len(parquet_meta["checksum_sha256"]) == 64

    parquet_path = parquet_meta["local_path"]
    df = pd.read_parquet(parquet_path)
    expected_cols = {
        "datetime",
        "zone",
        "total_load_mw",
        "mix_coal",
        "mix_solar",
        "mix_wind",
        "mix_hydro",
        "mix_gas",
        "mix_geothermal",
        "mix_biomass",
        "mix_oil",
    }
    assert expected_cols.issubset(set(df.columns))
    assert df["total_load_mw"].notna().all()
    assert df["mix_coal"].notna().all()

    # Verifikasi DuckDB (engine silver.py Node B) dapat membaca & meng-cast kolomnya
    con = duckdb.connect(":memory:")
    cnt = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?) WHERE TRY_CAST(datetime AS TIMESTAMP) IS NOT NULL AND TRY_CAST(total_load_mw AS DOUBLE) >= 0",
        [parquet_path],
    ).fetchone()[0]
    assert cnt == 24
