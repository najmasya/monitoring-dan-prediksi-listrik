from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd

from . import db
from .model import DEFAULT_FEATURES, ChampionModel, get_model, get_weather_model
from .weather import WEATHER_FEATURES, load_weather_features

logger = logging.getLogger("inference_api.predictor")

NAIVE_VERSION = "naive-persistence"
_EVENT_TIME_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})T(?P<hour>\d{2})-(?P<minute>\d{2})-(?P<second>\d{2})Z$"
)


@dataclass
class Prediction:
    value: float | None
    status: str
    model_version: str
    event_ts: datetime | None
    target_ts: datetime | None
    error: str | None = None


def parse_observation_time(payload: dict[str, Any], *, allow_id_fallback: bool = True) -> datetime | None:
    raw = payload.get("datetime")
    parsed: datetime | None = None
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            if not allow_id_fallback:
                return None
    elif raw is not None and not allow_id_fallback:
        return None
    if parsed is None:
        event_id = payload.get("event_id")
        if isinstance(event_id, str):
            token = event_id.split(":")[-1]
            match = _EVENT_TIME_RE.match(token)
            if match:
                try:
                    parsed = datetime.fromisoformat(
                        f"{match.group('date')}T{match.group('hour')}:"
                        f"{match.group('minute')}:{match.group('second')}+00:00"
                    )
                except ValueError:
                    return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    try:
        return parsed.astimezone(timezone.utc)
    except OverflowError:
        return None


def parse_event_time(payload: dict[str, Any]) -> datetime | None:
    observed_at = parse_observation_time(payload)
    return observed_at.replace(minute=0, second=0, microsecond=0) if observed_at else None


def _series_from_history(
    history: list[tuple[datetime, float]],
    event_ts: datetime,
    input_value: float | None,
) -> pd.Series:
    values: dict[datetime, float] = {}
    for ts, value in history:
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        values[ts.astimezone(timezone.utc)] = float(value)
    if input_value is not None:
        values[event_ts] = float(input_value)
    series = pd.Series(values, dtype="float64").sort_index()
    if series.empty:
        series = pd.Series(dtype="float64", index=pd.DatetimeIndex([], tz="UTC"))
    return series


def _feature_row(
    series: pd.Series,
    event_ts: datetime,
    target_ts: datetime,
) -> tuple[dict[str, float], float | None, float | None]:
    def at(ts: datetime) -> float:
        if ts not in series.index:
            return math.nan
        value = series.loc[ts]
        if isinstance(value, pd.Series):
            value = value.iloc[-1]
        return float(value) if pd.notna(value) else math.nan

    lag_1h = at(event_ts)
    window_start = target_ts - timedelta(hours=24)
    window_end = target_ts - timedelta(hours=1)
    window = series.loc[(series.index >= window_start) & (series.index <= window_end)].dropna()
    rolling_mean = float(window.mean()) if not window.empty else math.nan
    rolling_std = float(window.std(ddof=1)) if len(window) >= 2 else math.nan

    row = {
        "hour_of_day": float(target_ts.hour),
        "day_of_week": float(target_ts.weekday()),
        "is_weekend": float(target_ts.weekday() >= 5),
        "month": float(target_ts.month),
        "lag_1h": lag_1h,
        "lag_2h": at(event_ts - timedelta(hours=1)),
        "rolling_mean_24h": rolling_mean,
        "rolling_std_24h": rolling_std,
        "lag_24h": at(target_ts - timedelta(hours=24)),
        "lag_168h": at(target_ts - timedelta(hours=168)),
    }
    return row, lag_1h, at(target_ts - timedelta(hours=24))


def _inverse_target(raw_value: float, target_mode: str, lag_1h: float | None, lag_24h: float | None) -> float:
    mode = (target_mode or "level").lower()
    if mode in ("diff", "delta", "diff_1h", "diff_lag1"):
        if lag_1h is None or not math.isfinite(lag_1h):
            raise ValueError("lag_1h tidak tersedia untuk inversi diff")
        return lag_1h + raw_value
    if mode in ("diff_24h", "diff24", "seasonal_diff", "diff_lag24"):
        if lag_24h is None or not math.isfinite(lag_24h):
            raise ValueError("lag_24h tidak tersedia untuk inversi diff_24h")
        return lag_24h + raw_value
    return raw_value


def _score(model, loaded, row, lag_1h, lag_24h):
    features = model.features or DEFAULT_FEATURES
    frame = pd.DataFrame([{name: row.get(name, math.nan) for name in features}])
    result = loaded.predict(frame)
    if isinstance(result, pd.DataFrame):
        raw_value = float(result.iloc[0, 0])
    elif isinstance(result, pd.Series):
        raw_value = float(result.iloc[0])
    else:
        raw_value = float(result[0])
    value = _inverse_target(raw_value, model.target_mode, lag_1h, lag_24h)
    if not math.isfinite(value):
        raise ValueError("prediksi tidak finite")
    return value


def predict(payload: dict[str, Any], model: ChampionModel | None = None) -> Prediction:
    model = model or get_model()
    event_ts = parse_event_time(payload)
    target_ts = event_ts + timedelta(hours=1) if event_ts else None
    input_value = payload.get("total_load_mw")
    try:
        input_value = float(input_value) if input_value is not None else None
    except (TypeError, ValueError):
        input_value = None
    zone = str(payload.get("zone") or "ID")

    if event_ts is None or target_ts is None:
        return Prediction(
            value=input_value,
            status="fallback" if input_value is not None else "error",
            model_version=NAIVE_VERSION,
            event_ts=None,
            target_ts=None,
            error="datetime/event_id tidak valid",
        )

    try:
        history = db.load_demand_history(
            zone,
            event_ts,
            hours=model.settings.model_history_hours,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Gagal memuat history demand: %s", exc)
        history = []

    series = _series_from_history(history, event_ts, input_value)
    row, lag_1h, lag_24h = _feature_row(series, event_ts, target_ts)
    weather_model = get_weather_model() if zone == "ID" else None
    weather_note = None
    if weather_model is not None:
        try:
            weather_artifact = weather_model.raw if weather_model.is_loaded() else weather_model.load()
            if weather_artifact is None:
                weather_note = "Model cuaca belum tersedia"
            else:
                requested_weather = [feature for feature in weather_model.features if feature in WEATHER_FEATURES]
            if weather_artifact is not None and (
                not requested_weather or set(weather_model.features) - (row.keys() | set(requested_weather))
            ):
                weather_note = "Skema fitur model cuaca tidak cocok"
            elif weather_artifact is not None:
                # Also cap at processing time in case the incoming clock is ahead.
                cutoff = min(parse_observation_time(payload) or event_ts, datetime.now(timezone.utc))
                weather_values = load_weather_features(target_ts, cutoff, requested_weather)
                if weather_values is None or not all(math.isfinite(value) for value in weather_values.values()):
                    weather_note = "Cakupan cuaca historis tidak mencukupi"
                else:
                    value = _score(weather_model, weather_artifact, {**row, **weather_values},
                                   lag_1h, lag_24h)
                    return Prediction(value, "ok", weather_model.version, event_ts, target_ts)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Jalur prediksi cuaca gagal: %s", type(exc).__name__)
            weather_note = "Pengambilan fitur atau prediksi cuaca gagal"

    try:
        loaded = model.raw if model.is_loaded() else model.load()
        if loaded is None:
            raise ValueError("model belum tersedia")
        score_row = dict(row)
        model_weather = [f for f in (model.features or []) if f in WEATHER_FEATURES]
        if model_weather:
            cutoff = min(parse_observation_time(payload) or event_ts, datetime.now(timezone.utc))
            weather_values = load_weather_features(target_ts, cutoff, model_weather)
            if weather_values is None or not all(math.isfinite(v) for v in weather_values.values()):
                raise ValueError("cakupan cuaca historis tidak mencukupi")
            score_row.update(weather_values)
        value = _score(model, loaded, score_row, lag_1h, lag_24h)
        return Prediction(
            value=value,
            status="ok",
            model_version=model.version,
            event_ts=event_ts,
            target_ts=target_ts,
            error=weather_note,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Prediksi model gagal, fallback ke naive persistence: %s", exc)
        return Prediction(
            value=input_value,
            status="fallback" if input_value is not None else "error",
            model_version=NAIVE_VERSION,
            event_ts=event_ts,
            target_ts=target_ts,
            error=str(exc),
        )
