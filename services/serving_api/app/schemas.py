from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class DemandPoint(BaseModel):
    ba: str
    ts_utc: datetime
    demand_mwh: float | None = None


class GenerationMixPoint(BaseModel):
    ba: str
    ts_utc: datetime
    fuel_type: str
    generation_mwh: float | None = None
    is_renewable: bool | None = None


class ForecastAccuracyPoint(BaseModel):
    ba: str
    ts_utc: datetime
    model_version: str
    actual: float | None = None
    predicted: float | None = None
    abs_error: float | None = None


class PredictionPoint(BaseModel):
    input_record_id: str
    model_version: str
    predicted_at: datetime
    value: float | None = None
    status: str
