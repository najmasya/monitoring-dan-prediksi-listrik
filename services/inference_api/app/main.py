"""Inference API - Node D (Serve).

Menerima ``POST /predict`` dari consumer Node A, memuat model hourly champion
dari MLflow Node C, membangun fitur dari history demand di Postgres serving,
lalu menulis hasil ke ``stream.fact_prediction``.
"""
from __future__ import annotations

import logging
import math
import time
from datetime import datetime

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from prometheus_fastapi_instrumentator import Instrumentator

from . import db, predictor, security
from .model import get_model, get_weather_model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("inference_api")

app = FastAPI(
    title="Inference API",
    description="Node D - model hourly champion dari MLflow Node C dan fact_prediction.",
    version="2.0.0",
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics")
app.middleware("http")(security.rbac_audit_middleware)


class PredictIn(BaseModel):
    event_id: str = Field(..., min_length=1, description="event_id unik: {topic}:{zone}:{event_time_utc}")
    datetime: str | None = Field(None, description="ISO 8601 UTC observation time")
    total_load_mw: float | None = Field(None, description="Beban listrik aktual (MW)")
    zone: str | None = Field(None, description="Kode zona/BA, mis. ID")


class PredictOut(BaseModel):
    event_id: str
    model_version: str
    value: float | None
    status: str
    event_ts: datetime | None = None
    target_ts: datetime | None = None
    latency_ms: float | None = None


@app.get("/health")
def health() -> dict:
    model = get_model()
    weather_model = get_weather_model()
    db_ok = db.ping()
    return {
        "status": "ok" if (model.is_loaded() and db_ok) else "degraded",
        "service": "inference_api",
        "model_loaded": model.is_loaded(),
        "model_version": model.version,
        "model_version_number": model.version_number,
        "model_run_id": model.run_id,
        "target_mode": model.target_mode,
        "feature_count": len(model.features),
        "features": model.features,
        "weather_model_enabled": weather_model is not None,
        "weather_model_loaded": weather_model is not None and weather_model.is_loaded(),
        "weather_model_version": weather_model.version if weather_model and weather_model.is_loaded() else None,
        "db_ok": db_ok,
    }


@app.post("/predict", response_model=PredictOut)
def predict(payload: PredictIn) -> PredictOut:
    started = time.perf_counter()
    inputs = payload.model_dump()
    if payload.total_load_mw is not None:
        if not math.isfinite(payload.total_load_mw) or payload.total_load_mw < 0:
            raise HTTPException(status_code=422, detail="total_load_mw must be finite and nonnegative")
        observed_at = predictor.parse_observation_time(inputs, allow_id_fallback=False)
        if observed_at is None:
            raise HTTPException(status_code=422, detail="A valid observation datetime is required for demand")
        try:
            db.upsert_live_demand(payload.zone or "ID", observed_at, payload.total_load_mw)
        except Exception as exc:  # noqa: BLE001
            logger.error("Gagal menulis live demand untuk %s: %s", payload.event_id, exc)
            raise HTTPException(status_code=503, detail="Gagal menulis live demand") from exc

    result = predictor.predict(inputs)
    latency_ms = (time.perf_counter() - started) * 1000

    try:
        db.insert_prediction(
            payload.event_id,
            result.model_version,
            result.value,
            result.status,
            event_ts=result.event_ts,
            target_ts=result.target_ts,
            input_value=payload.total_load_mw,
            latency_ms=latency_ms,
            error_message=result.error,
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("Gagal menulis stream.fact_prediction untuk %s: %s", payload.event_id, exc)
        raise HTTPException(status_code=503, detail="Gagal menulis fact_prediction") from exc

    return PredictOut(
        event_id=payload.event_id,
        model_version=result.model_version,
        value=result.value,
        status=result.status,
        event_ts=result.event_ts,
        target_ts=result.target_ts,
        latency_ms=latency_ms,
    )


@app.post("/weather")
def ingest_weather(event: dict) -> dict:
    """Simpan event cuaca stream (national_summary atau weather_telemetry) ke Postgres serving."""
    stream_type = str(event.get("stream_type") or "")
    try:
        if stream_type == "national_summary" or (event.get("data") or {}).get("zone") == "ID":
            db.insert_weather_national(event)
            return {"status": "ok", "target": "stream.weather_national", "event_id": event.get("event_id")}
        db.insert_weather_city(event)
        return {"status": "ok", "target": "stream.weather_city", "event_id": event.get("event_id")}
    except Exception as exc:  # noqa: BLE001
        logger.error("Gagal menulis weather event %s: %s", event.get("event_id"), exc)
        raise HTTPException(status_code=503, detail="Gagal menulis weather stream") from exc


@app.get("/admin/audit")
def get_admin_audit(limit: int = 100) -> list[dict]:
    return security.get_audit_entries(max(1, min(limit, 500)))


@app.get("/admin/security-status")
def get_security_status() -> dict:
    return {
        "auth_enabled": security.is_auth_enabled(),
        "roles": ["viewer", "operator", "admin"],
        "service": "inference_api",
    }


@app.on_event("startup")
def _on_startup() -> None:
    logger.info("Startup: memuat model hourly champion dari MLflow Node C...")
    get_model().load(force=True)
    weather_model = get_weather_model()
    if weather_model is not None:
        weather_model.load(force=True)
