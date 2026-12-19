"""Serving API - Node D (read-only).

Menyajikan data gold marts (dipublish Airflow Node B) dan hasil inference lokal
dari Postgres serving memakai role ``serving_ro``. Menyediakan endpoint read-only,
OpenAPI otomatis, validasi tanggal (4xx), dan ``/metrics`` untuk Prometheus.
"""
from __future__ import annotations

from datetime import datetime
import re
from typing import Any, Literal

import psycopg
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from . import db, observations, queries, security
from .schemas import (
    DemandPoint,
    ForecastAccuracyPoint,
    GenerationMixPoint,
    PeriodicForecastPoint,
    PredictionPoint,
)

MAX_LIMIT = 100_000

app = FastAPI(
    title="Serving API",
    description="Node D - endpoint read-only untuk gold marts dan hasil inference.",
    version="1.0.0",
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics")
app.middleware("http")(security.rbac_audit_middleware)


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


@app.get("/dimensions")
def get_dimensions() -> dict[str, Any]:
    return queries.dimensions()


@app.get("/observations", responses={503: {"description": "Bronze unavailable or scan limit exceeded"}})
def get_observations(
    source: observations.Source,
    location: str = Query(..., min_length=1, max_length=64, description="Demand zone or weather city slug"),
    limit: int = Query(50, ge=1, le=200),
) -> list[observations.Observation]:
    """Read stream observations, newest first, from today and the previous six UTC dates."""
    pattern = observations.ZONE_PATTERN if source == "demand" else observations.CITY_PATTERN
    if not re.fullmatch(pattern, location):
        raise HTTPException(status_code=422, detail=f"Invalid {source} location")
    try:
        return observations.recent(source, location, limit)
    except observations.ObservationsUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except (BotoCoreError, ClientError) as exc:
        raise HTTPException(status_code=503, detail="Bronze storage unavailable") from exc


@app.get("/demand/profile")
def get_demand_profile(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.demand_profile(ba, start, end)


@app.get("/demand/coverage")
def get_demand_coverage(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.demand_coverage(ba, start, end)


@app.get("/demand/peaks")
def get_demand_peaks(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    limit: int = Query(10, ge=1, le=100),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.demand_peaks(ba, start, end, limit)


@app.get("/demand", response_model=list[DemandPoint])
def get_demand(
    ba: str = Query("ID", description="Zona / Balancing Authority"),
    start: datetime | None = Query(None, description="ISO 8601, mis. 2024-01-01T00:00:00Z"),
    end: datetime | None = Query(None),
    limit: int = Query(1000, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.demand(ba, start, end, limit)


@app.get("/generation-mix", response_model=list[GenerationMixPoint])
def get_generation_mix(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    fuel_type: str | None = Query(None, description="mis. solar, coal, hydro"),
    limit: int = Query(1000, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.generation_mix(ba, start, end, fuel_type, limit)


@app.get("/generation/summary")
def get_generation_summary(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
) -> dict[str, Any]:
    _validate_range(start, end)
    return queries.generation_summary(ba, start, end)


@app.get("/generation/share")
def get_generation_share(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    bucket: str = Query("hour", pattern="^(hour|day)$"),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.generation_share(ba, start, end, bucket)


@app.get("/forecast-accuracy", response_model=list[ForecastAccuracyPoint])
def get_forecast_accuracy(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
    limit: int = Query(1000, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.forecast_accuracy(ba, start, end, model_version, limit)


@app.get("/forecast/periodic", response_model=list[PeriodicForecastPoint])
def get_periodic_forecasts(
    horizon: Literal["daily", "weekly"] | None = Query(None),
    ba: str | None = Query(None, min_length=1, max_length=64),
    limit: int = Query(1000, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    return queries.periodic_forecasts(horizon, ba, limit)


@app.get("/forecast/periodic/latest", response_model=list[PeriodicForecastPoint])
def get_latest_periodic_forecasts(
    horizon: Literal["daily", "weekly"] | None = Query(None),
    ba: str | None = Query(None, min_length=1, max_length=64),
) -> list[dict[str, Any]]:
    return queries.latest_periodic_forecasts(horizon, ba)


@app.get("/forecast/summary")
def get_forecast_summary(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.forecast_summary(ba, start, end, model_version)


@app.get("/forecast/stream")
def get_forecast_stream(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
    status: str | None = Query(None, pattern="^(ok|error|fallback)$"),
    limit: int = Query(1000, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.forecast_stream(ba, start, end, model_version, status, limit)


@app.get("/predictions")
def get_predictions(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
    status: str | None = Query(None, pattern="^(ok|error|fallback)$"),
    limit: int = Query(200, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    _validate_range(start, end)
    return queries.predictions(ba, status, model_version, start, end, limit)


@app.get("/predictions/summary")
def get_predictions_summary(
    ba: str = Query("ID"),
    start: datetime | None = Query(None),
    end: datetime | None = Query(None),
    model_version: str | None = Query(None),
) -> dict[str, Any]:
    _validate_range(start, end)
    return queries.predictions_summary(ba, start, end, model_version)


@app.get("/data/health")
def get_data_health(ba: str = Query("ID")) -> dict[str, Any]:
    return queries.data_health(ba)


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


@app.get("/admin/audit")
def get_admin_audit(limit: int = Query(100, ge=1, le=500)) -> list[dict[str, Any]]:
    return security.get_audit_entries(limit)


@app.get("/admin/security-status")
def get_security_status() -> dict[str, Any]:
    return {
        "auth_enabled": security.is_auth_enabled(),
        "roles": ["viewer", "operator", "admin"],
        "service": "serving_api",
    }
