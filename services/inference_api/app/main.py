"""Inference API - Node D (Serve).

Menerima ``POST /predict`` dari consumer Node A (Laptop 1), memuat model
``demand_forecaster@champion`` dari MLflow Node C (Laptop 3), menulis hasil ke
``stream.fact_prediction`` di Postgres serving lokal, dan mengekspos ``/metrics``
untuk Prometheus.
"""
from __future__ import annotations

import logging

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from prometheus_fastapi_instrumentator import Instrumentator

from . import db, predictor
from .model import get_model

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("inference_api")

app = FastAPI(
    title="Inference API",
    description="Node D - memuat model champion dari MLflow Node C dan menulis fact_prediction.",
    version="1.0.0",
)

Instrumentator().instrument(app).expose(app, endpoint="/metrics")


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


@app.get("/health")
def health() -> dict:
    model = get_model()
    db_ok = db.ping()
    return {
        "status": "ok" if (model.is_loaded() and db_ok) else "degraded",
        "service": "inference_api",
        "model_loaded": model.is_loaded(),
        "model_version": model.version,
        "db_ok": db_ok,
    }


@app.post("/predict", response_model=PredictOut)
def predict(payload: PredictIn) -> PredictOut:
    data = payload.model_dump()
    value, status, model_version = predictor.predict(data)

    try:
        db.insert_prediction(payload.event_id, model_version, value, status)
    except Exception as exc:  # noqa: BLE001
        logger.error("Gagal menulis stream.fact_prediction untuk %s: %s", payload.event_id, exc)
        raise HTTPException(status_code=503, detail="Gagal menulis fact_prediction") from exc

    return PredictOut(
        event_id=payload.event_id,
        model_version=model_version,
        value=value,
        status=status,
    )


@app.on_event("startup")
def _on_startup() -> None:
    logger.info("Startup: memuat model champion dari MLflow Node C...")
    get_model().load(force=True)
