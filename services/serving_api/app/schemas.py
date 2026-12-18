from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class DemandObservation(BaseModel):
    observed_at: datetime
    zone: str
    total_load_mw: float | None


class WeatherObservation(BaseModel):
    observed_at: datetime
    city: str
    temperature_2m: float | None
    relative_humidity_2m: float | None
    precipitation: float | None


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
