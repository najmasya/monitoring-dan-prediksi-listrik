"""Serving API - Node D (read-only).

Menyajikan data gold marts (dipublish Airflow Node B) dan hasil inference lokal
dari Postgres serving memakai role ``serving_ro``. Menyediakan 10 query, OpenAPI
otomatis, validasi tanggal (4xx), dan ``/metrics`` untuk Prometheus.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from . import db, queries
from .schemas import (
    DemandPoint,
    ForecastAccuracyPoint,
    GenerationMixPoint,
    PredictionPoint,
)

app = FastAPI(
    title="Serving API",
    description="Node D - endpoint read-only untuk gold marts dan hasil inference.",
    version="1.0.0",
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics")


@app.exception_handler(psycopg.Error)
async def _pg_error_handler(_request, exc: psycopg.Error) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": f"Database tidak tersedia: {exc}"})


def _validate_range(start: datetime | None, end: datetime | None) -> None:
    if start and end and start > end:
        raise HTTPException(status_code=400, detail="start harus <= end")


@app.get("/health")
def health() -> dict[str, Any]:
    db_ok = db.ping()
    return {"status": "ok" if db_ok else "degraded", "service": "serving_api", "db_ok": db_ok}


@app.get("/demand", response_model=list[DemandPoint])
def get_demand(
    ba: str = Query("ID", description="Zona / Balancing Authority"),
    start: datetime | None = Query(None, description="ISO 8601, mis. 2024-01-01T00:00:00Z"),
    end: datetime | None = Query(None),
    limit: int = Query(1000, ge=1, le=10000),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.demand(ba, start, end, limit)


@app.get("/generation-mix", response_model=list[GenerationMixPoint])
def get_generation_mix(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    fuel_type: str | None = Query(None, description="mis. solar, coal, hydro"),
    limit: int = Query(1000, ge=1, le=10000),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.generation_mix(ba, start, end, fuel_type, limit)


@app.get("/forecast-accuracy", response_model=list[ForecastAccuracyPoint])
def get_forecast_accuracy(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
    limit: int = Query(1000, ge=1, le=10000),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.forecast_accuracy(ba, start, end, model_version, limit)


@app.get("/forecast/latest", response_model=list[PredictionPoint])
def get_latest_predictions(
    ba: str = Query("ID"),
    limit: int = Query(50, ge=1, le=1000),
) -> list[dict[str, Any]]:
    return queries.latest_predictions(ba, limit)


@app.get("/freshness")
def get_freshness(ba: str = Query("ID")) -> dict[str, Any]:
    return queries.freshness(ba)


@app.get("/kpi/summary")
def get_kpi_summary(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
) -> dict[str, Any]:
    _validate_range(start, end)
    return queries.kpi_summary(ba, start, end)


@app.get("/renewable-share")
def get_renewable_share(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
) -> dict[str, Any]:
    _validate_range(start, end)
    return queries.renewable_share(ba, start, end)


@app.get("/lineage")
def get_lineage(limit: int = Query(100, ge=1, le=1000)) -> list[dict[str, Any]]:
    return queries.lineage(limit)


@app.get("/catalog")
def get_catalog() -> list[dict[str, Any]]:
    return queries.catalog()


@app.get("/metadata")
def get_metadata() -> list[dict[str, Any]]:
    return queries.metadata()
