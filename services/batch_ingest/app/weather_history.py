"""Historical Open-Meteo weather ingestion aligned with Electricity Maps batch range.

Fetches hourly historical weather from Open-Meteo Archive API for representative
Indonesian cities, computes weather/renewable indicators, and aggregates them into
a single national (zone='ID') hourly series matching Electricity Maps granularity.
"""
from __future__ import annotations

import datetime
import io
import json
import logging
import time
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from .config import Settings, get_settings
from .storage import RawStorageManager

logger = logging.getLogger("weather_history")

ARCHIVE_API_URL = "https://archive-api.open-meteo.com/v1/archive"

# Same 13-city national grid representation weighted by BPS 2024 distributed electricity (sum = 1.0000)
INDONESIA_LOCATIONS: dict[str, dict[str, Any]] = {
    "jakarta": {"name": "Jakarta", "latitude": -6.2088, "longitude": 106.8456, "weight": 0.2174},
    "bandung": {"name": "Bandung", "latitude": -6.9175, "longitude": 107.6191, "weight": 0.2013},
    "surabaya": {"name": "Surabaya", "latitude": -7.2575, "longitude": 112.7521, "weight": 0.1447},
    "semarang": {"name": "Semarang", "latitude": -6.9667, "longitude": 110.4167, "weight": 0.1120},
    "denpasar": {"name": "Denpasar", "latitude": -8.6705, "longitude": 115.2126, "weight": 0.0379},
    "medan": {"name": "Medan", "latitude": 3.5952, "longitude": 98.6722, "weight": 0.1122},
    "palembang": {"name": "Palembang", "latitude": -2.9761, "longitude": 104.7754, "weight": 0.0583},
    "balikpapan": {"name": "Balikpapan", "latitude": -1.2379, "longitude": 116.8529, "weight": 0.0333},
    "pontianak": {"name": "Pontianak", "latitude": -0.0263, "longitude": 109.3425, "weight": 0.0181},
    "makassar": {"name": "Makassar", "latitude": -5.1477, "longitude": 119.4327, "weight": 0.0357},
    "manado": {"name": "Manado", "latitude": 1.4748, "longitude": 124.8421, "weight": 0.0155},
    "ambon": {"name": "Ambon", "latitude": -3.6954, "longitude": 128.1814, "weight": 0.0066},
    "jayapura": {"name": "Jayapura", "latitude": -2.5916, "longitude": 140.6690, "weight": 0.0070},
}

HOURLY_VARIABLES = (
    "temperature_2m,apparent_temperature,relative_humidity_2m,"
    "shortwave_radiation,cloud_cover,wind_speed_10m,"
    "precipitation,weather_code,is_day"
)


def _calc_weather_factor(temp: float, humidity: float, cloud: float, precip: float) -> float:
    factor = 1.0
    if temp < 22.0:
        factor += (22.0 - temp) * 0.01
    elif temp > 28.0:
        factor += (temp - 28.0) * 0.03
    if humidity > 80.0:
        factor += (humidity - 80.0) * 0.001
    factor += (cloud / 100.0) * 0.1
    if precip > 0.0:
        factor += min(precip * 0.02, 0.1)
    return round(factor, 3)


def _calc_solar_potential(radiation: float, cloud: float, is_day: bool) -> float:
    if not is_day:
        return 0.0
    base = min(radiation / 1000.0, 1.0)
    cloud_effect = 1.0 - (cloud / 100.0) * 0.7
    return round(base * cloud_effect, 3)


def _calc_wind_potential(wind_speed: float) -> float:
    if wind_speed < 12.6:
        return 0.0
    if wind_speed < 25.0:
        return round(min((wind_speed - 12.6) / 12.4, 1.0), 3)
    return 1.0


def extract_electricity_date_range(*record_lists: list[dict[str, Any]]) -> tuple[str | None, str | None]:
    """Extract (min_date, max_date) in YYYY-MM-DD (UTC) from Electricity Maps records."""
    timestamps: list[datetime.date] = []
    for records in record_lists:
        for item in records or []:
            dt_raw = item.get("datetime") or item.get("ts_utc")
            if not dt_raw:
                continue
            try:
                dt = datetime.datetime.fromisoformat(str(dt_raw).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=datetime.timezone.utc)
                timestamps.append(dt.astimezone(datetime.timezone.utc).date())
            except ValueError:
                continue
    if not timestamps:
        return None, None
    return min(timestamps).isoformat(), max(timestamps).isoformat()


def _date_chunks(start_d: datetime.date, end_d: datetime.date, chunk_days: int = 90) -> list[tuple[str, str]]:
    chunks: list[tuple[str, str]] = []
    cur = start_d
    delta = datetime.timedelta(days=chunk_days - 1)
    while cur <= end_d:
        nxt = min(cur + delta, end_d)
        chunks.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt + datetime.timedelta(days=1)
    return chunks


def fetch_historical_weather(
    start_date: str,
    end_date: str,
    chunk_days: int = 365,
    timeout: int = 45,
) -> list[dict[str, Any]]:
    """Fetch hourly historical weather for all Indonesian cities and aggregate to national zone 'ID'."""
    start_d = datetime.date.fromisoformat(start_date[:10])
    end_d = datetime.date.fromisoformat(end_date[:10])
    # Open-Meteo Archive API only supports dates up to yesterday/today; clamp future dates
    today_utc = datetime.datetime.now(datetime.timezone.utc).date()
    if end_d > today_utc:
        end_d = today_utc
    if start_d > end_d:
        return []

    loc_items = list(INDONESIA_LOCATIONS.items())
    latitudes = ",".join(str(loc["latitude"]) for _, loc in loc_items)
    longitudes = ",".join(str(loc["longitude"]) for _, loc in loc_items)

    # Accumulate weighted sums per UTC timestamp: ts -> metric sums
    accum: dict[str, dict[str, float]] = {}

    chunks = _date_chunks(start_d, end_d, chunk_days=chunk_days)
    for chunk_idx, (chunk_start, chunk_end) in enumerate(chunks):
        params = {
            "latitude": latitudes,
            "longitude": longitudes,
            "start_date": chunk_start,
            "end_date": chunk_end,
            "hourly": HOURLY_VARIABLES,
            "timezone": "UTC",
        }
        payload = None
        for attempt in range(4):
            resp = requests.get(ARCHIVE_API_URL, params=params, timeout=timeout)
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = int(resp.headers.get("Retry-After", 15 * (attempt + 1)))
                logger.warning("Open-Meteo %s pada chunk %s..%s, tunggu %ds...", resp.status_code, chunk_start, chunk_end, retry_after)
                time.sleep(retry_after)
                continue
            resp.raise_for_status()
            payload = resp.json()
            break
        if payload is None:
            resp.raise_for_status()
        if chunk_idx < len(chunks) - 1:
            time.sleep(2.0)
        entries = payload if isinstance(payload, list) else [payload]

        for (loc_id, loc_meta), entry in zip(loc_items, entries):
            weight = float(loc_meta["weight"])
            hourly = entry.get("hourly", {}) if isinstance(entry, dict) else {}
            times = hourly.get("time") or []
            temps = hourly.get("temperature_2m") or []
            app_temps = hourly.get("apparent_temperature") or []
            humids = hourly.get("relative_humidity_2m") or []
            rads = hourly.get("shortwave_radiation") or []
            clouds = hourly.get("cloud_cover") or []
            winds = hourly.get("wind_speed_10m") or []
            precips = hourly.get("precipitation") or []
            is_days = hourly.get("is_day") or []

            for idx, ts_raw in enumerate(times):
                temp = temps[idx] if idx < len(temps) else None
                if temp is None:
                    continue
                ts_iso = f"{ts_raw}:00+00:00" if len(ts_raw) == 16 else str(ts_raw)
                app_t = float(app_temps[idx] if idx < len(app_temps) and app_temps[idx] is not None else temp)
                hum = float(humids[idx] if idx < len(humids) and humids[idx] is not None else 0.0)
                rad = float(rads[idx] if idx < len(rads) and rads[idx] is not None else 0.0)
                cld = float(clouds[idx] if idx < len(clouds) and clouds[idx] is not None else 0.0)
                wnd = float(winds[idx] if idx < len(winds) and winds[idx] is not None else 0.0)
                prc = float(precips[idx] if idx < len(precips) and precips[idx] is not None else 0.0)
                day_flag = bool(is_days[idx] if idx < len(is_days) and is_days[idx] is not None else 1)

                wf = _calc_weather_factor(float(temp), hum, cld, prc)
                sp = _calc_solar_potential(rad, cld, day_flag)
                wp = _calc_wind_potential(wnd)

                bucket = accum.setdefault(
                    ts_iso,
                    {
                        "weight_sum": 0.0,
                        "temperature_2m": 0.0,
                        "apparent_temperature": 0.0,
                        "relative_humidity_2m": 0.0,
                        "shortwave_radiation": 0.0,
                        "cloud_cover": 0.0,
                        "wind_speed_10m": 0.0,
                        "precipitation": 0.0,
                        "weather_factor": 0.0,
                        "solar_potential": 0.0,
                        "wind_potential": 0.0,
                        "cities_count": 0.0,
                    },
                )
                bucket["weight_sum"] += weight
                bucket["temperature_2m"] += float(temp) * weight
                bucket["apparent_temperature"] += app_t * weight
                bucket["relative_humidity_2m"] += hum * weight
                bucket["shortwave_radiation"] += rad * weight
                bucket["cloud_cover"] += cld * weight
                bucket["wind_speed_10m"] += wnd * weight
                bucket["precipitation"] += prc * weight
                bucket["weather_factor"] += wf * weight
                bucket["solar_potential"] += sp * weight
                bucket["wind_potential"] += wp * weight
                bucket["cities_count"] += 1.0

    national_rows: list[dict[str, Any]] = []
    for ts_iso in sorted(accum.keys()):
        b = accum[ts_iso]
        w = b["weight_sum"]
        if w <= 0.0:
            continue
        national_rows.append(
            {
                "datetime": ts_iso,
                "zone": "ID",
                "cities_aggregated": int(b["cities_count"]),
                "temperature_2m": round(b["temperature_2m"] / w, 2),
                "apparent_temperature": round(b["apparent_temperature"] / w, 2),
                "relative_humidity_2m": round(b["relative_humidity_2m"] / w, 2),
                "shortwave_radiation": round(b["shortwave_radiation"] / w, 2),
                "cloud_cover": round(b["cloud_cover"] / w, 2),
                "wind_speed_10m": round(b["wind_speed_10m"] / w, 2),
                "precipitation": round(b["precipitation"] / w, 3),
                "weather_factor": round(b["weather_factor"] / w, 3),
                "solar_potential": round(b["solar_potential"] / w, 3),
                "wind_potential": round(b["wind_potential"] / w, 3),
            }
        )
    return national_rows


def run_weather_historical_ingestion(
    start_date: str,
    end_date: str,
    batch_id: str | None = None,
    settings: Settings | None = None,
    storage: RawStorageManager | None = None,
) -> dict[str, Any]:
    """Fetch national aggregated historical weather and store Parquet + JSON to Bronze."""
    cfg = settings or get_settings()
    store = storage or RawStorageManager(cfg)
    active_batch_id = batch_id or f"weather_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S')}"

    rows = fetch_historical_weather(start_date=start_date, end_date=end_date)
    if not rows:
        return {
            "status": "empty",
            "batch_id": active_batch_id,
            "start_date": start_date,
            "end_date": end_date,
            "row_count": 0,
            "cities": len(INDONESIA_LOCATIONS),
        }

    df = pd.DataFrame(rows)
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    parquet_bytes = buf.getvalue()

    object_key = f"bronze/open_meteo/batch/{active_batch_id}_weather_hourly.parquet"
    uploaded = False
    if store._s3_client is not None:
        try:
            store._s3_client.put_object(
                Bucket=cfg.lake_bucket,
                Key=object_key,
                Body=parquet_bytes,
                ContentType="application/vnd.apache.parquet",
            )
            uploaded = True
        except Exception as exc:
            logger.warning("Gagal upload weather parquet ke MinIO (%s), fallback ke lokal", exc)

    local_dir = Path(cfg.local_raw_dir) / "open_meteo"
    local_dir.mkdir(parents=True, exist_ok=True)
    local_path = local_dir / f"{active_batch_id}_weather_hourly.parquet"
    local_path.write_bytes(parquet_bytes)

    return {
        "status": "success",
        "batch_id": active_batch_id,
        "start_date": start_date,
        "end_date": end_date,
        "row_count": len(rows),
        "cities": len(INDONESIA_LOCATIONS),
        "minio_uri": f"s3://{cfg.lake_bucket}/{object_key}" if uploaded else None,
        "local_parquet": str(local_path),
    }
