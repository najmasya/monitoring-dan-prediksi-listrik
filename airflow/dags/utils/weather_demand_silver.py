"""Build one Silver partition at UTC hourly grain, with ID demand as the left side.

Each city/hour uses its latest source observation, not an estimate of the hourly
precipitation total. Per-metric means use only cities with a non-null selected
value; coverage is their weight divided by the full catalog weight.
"""
import json
import logging
import math
import os
import re
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from utils.minio_client import LAKE_BUCKET, get_s3_client

logger = logging.getLogger(__name__)

ZONE = "ID"
METRICS = ("temperature_2m", "relative_humidity_2m", "precipitation")
SCHEMA = pa.schema([
    ("datetime", pa.timestamp("us", tz="UTC")),
    ("zone", pa.string()),
    ("total_load_mw", pa.float64()),
    *((metric, pa.float64()) for metric in METRICS),
    *((f"{metric}_coverage", pa.float64()) for metric in METRICS),
])


def _partition(mode, date, month):
    if mode not in ("batch", "stream"):
        raise ValueError("mode must be batch or stream")
    if mode == "stream":
        if month is not None or not isinstance(date, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", date):
            raise ValueError("stream requires date YYYY-MM-DD and no month")
        return "date", datetime.fromisoformat(date).date().isoformat()
    if (date is None) == (month is None):
        raise ValueError("batch requires exactly one of date or month")
    if isinstance(month, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}", month):
        return "month", datetime.fromisoformat(month + "-01").date().isoformat()[:7]
    if isinstance(date, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}(?:-[0-9]{2})?", date):
        return "month", datetime.fromisoformat(date + "-01" if len(date) == 7 else date).date().isoformat()[:7]
    raise ValueError("batch requires month YYYY-MM or date YYYY-MM[-DD]")


def _number(value):
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("expected a finite number or null")
    return float(value)


def _city_weights():
    default = Path(__file__).resolve().parents[3] / "config" / "weather_cities.json"
    path = Path(os.getenv("WEATHER_CITIES_FILE", str(default)))
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(catalog, dict) or not catalog:
        raise ValueError(f"{path}: expected a nonempty city mapping")
    weights = {}
    for city, entry in sorted(catalog.items()):
        try:
            if not re.fullmatch(r"[a-z0-9]+(?:[-_][a-z0-9]+)*", city):
                raise ValueError("invalid city slug")
            lat, lon, weight = (_number(entry[field]) for field in ("latitude", "longitude", "weight"))
            if not (-90 <= lat <= 90 and -180 <= lon <= 180 and weight > 0):
                raise ValueError("invalid coordinates or nonpositive weight")
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            raise ValueError(f"{path}: invalid city {city!r}: {exc}") from exc
        weights[city] = weight
    return weights


def _utc(value, *, allow_naive=False):
    if isinstance(value, str) and ("T" in value or " " in value):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        raise ValueError("expected a datetime")
    if value.utcoffset() is None:
        if not allow_naive:
            raise ValueError("stream datetime must have a UTC offset")
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _keys(s3, prefix, suffix_pattern):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=LAKE_BUCKET, Prefix=prefix)
    return sorted({
        obj["Key"] for page in pages for obj in page.get("Contents", [])
        if re.fullmatch(suffix_pattern, obj["Key"][len(prefix):])
    })


def _records(s3, key, columns=None):
    with closing(s3.get_object(Bucket=LAKE_BUCKET, Key=key)["Body"]) as body:
        payload = body.read()
    try:
        if columns is None:
            yield json.loads(payload)
        else:
            parquet = pq.ParquetFile(pa.BufferReader(payload))
            if not set(columns).issubset(parquet.schema_arrow.names):
                raise ValueError(f"expected columns {columns}")
            for batch in parquet.iter_batches(columns=list(columns)):
                yield from batch.to_pylist()
    except (ValueError, pa.ArrowException) as exc:
        raise ValueError(f"{key}: {exc}") from exc


def _hour(timestamp):
    return datetime(timestamp.year, timestamp.month, timestamp.day, timestamp.hour, tzinfo=timezone.utc)


def _keep_latest(rows, hour, rank, value):
    # The first rank component is source time. The remainder breaks exact source-time ties.
    if hour not in rows or rank > rows[hour][0]:
        rows[hour] = (rank, value)


def _demand_by_hour(s3, mode, partition):
    is_batch = mode == "batch"
    if is_batch:
        prefix = "bronze/batch/electricity/batch_parquet/"
        keys = _keys(s3, prefix, r"run=[^/]+/data\.parquet")
        columns = ("datetime", "zone", "total_load_mw")
    else:
        topic = os.getenv("KAFKA_TOPIC_DEMAND", "demand")
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+", topic) or topic in (".", ".."):
            raise ValueError("invalid KAFKA_TOPIC_DEMAND")
        prefix = f"bronze/stream/electricity/{topic}/date={partition}/"
        keys = _keys(s3, prefix, r"[^/]+\.json")
        columns = None

    rows = {}
    for key in keys:
        for index, event in enumerate(_records(s3, key, columns)):
            try:
                data = event if is_batch else event["data"]
                if data["zone"] != ZONE:
                    continue
                timestamp = _utc(data["datetime"], allow_naive=is_batch)
                if is_batch:
                    if timestamp.date().isoformat()[:7] != partition:
                        continue  # Electricity runs may legitimately span multiple months.
                    ingest = timestamp
                else:
                    if (timestamp.date().isoformat() != partition or _utc(event["event_time"]) != timestamp
                            or event["partition_key"] != ZONE or data.get("unit", "MW") != "MW"):
                        raise ValueError("inconsistent demand event time, zone, unit or UTC date partition")
                    ingest = _utc(event["ingest_time"])
                load = _number(data["total_load_mw"])
                if load is not None and load < 0:
                    raise ValueError("negative demand")
                _keep_latest(rows, _hour(timestamp), (timestamp, ingest, key, index), load)
            except (ValueError, KeyError, TypeError, OverflowError) as exc:
                raise ValueError(f"{key}, row {index + 1}: {exc}") from exc
    return rows


def _weather_by_hour(s3, mode, partition_dir, partition, weights, demand):
    is_batch = mode == "batch"
    weather = defaultdict(list)
    for city, weight in weights.items():
        prefix = f"bronze/{mode}/weather/city={city}/{partition_dir}/"
        keys = _keys(s3, prefix, r"data\.parquet" if is_batch else r"[^/]+\.json")
        columns = ("city", "datetime", *METRICS) if is_batch else None
        city_hours = {}
        for key in keys:
            for index, data in enumerate(_records(s3, key, columns)):
                try:
                    timestamp = _utc(data["datetime"], allow_naive=is_batch)
                    if data["city"] != city or timestamp.date().isoformat()[:len(partition)] != partition:
                        raise ValueError("weather record does not match its city or UTC time partition")
                    values = {metric: _number(data[metric]) for metric in METRICS}
                except (ValueError, KeyError, TypeError, OverflowError) as exc:
                    raise ValueError(f"{key}, row {index + 1}: {exc}") from exc
                hour = _hour(timestamp)
                if hour in demand:
                    _keep_latest(city_hours, hour, (timestamp, key, index), values)
        for hour, (_, values) in city_hours.items():
            weather[hour].append((weight, values))
    return weather


def transform_weather_demand_to_silver(mode: str, *, date: str | None = None, month: str | None = None) -> dict:
    """Rebuild and replace a partition; leave any existing output alone if no ID demand lands."""
    part_name, partition = _partition(mode, date, month)
    partition_dir = f"{part_name}={partition}"
    weights = _city_weights()
    total_weight = math.fsum(weights.values())
    s3 = get_s3_client()
    demand = _demand_by_hour(s3, mode, partition)
    result = {"mode": mode, part_name: partition, "rows": len(demand), "output": None}
    if not demand:
        logger.warning("No ID demand for %s/%s; no Silver partition written", mode, partition_dir)
        return result

    weather = _weather_by_hour(s3, mode, partition_dir, partition, weights, demand)
    rows = []
    for hour, (_, load) in sorted(demand.items()):
        row = {"datetime": hour, "zone": ZONE, "total_load_mw": load}
        for metric in METRICS:
            available = [(weight, values[metric]) for weight, values in weather[hour] if values[metric] is not None]
            weight_sum = math.fsum(weight for weight, _ in available)
            row[metric] = (
                math.fsum((weight / weight_sum) * value for weight, value in available) if available else None
            )
            row[f"{metric}_coverage"] = weight_sum / total_weight
        rows.append(row)

    target = f"silver/{mode}/weather_demand/zone={ZONE}/{partition_dir}/data.parquet"
    with pa.BufferOutputStream() as buffer:
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buffer)
        payload = buffer.getvalue().to_pybytes()
    s3.put_object(Bucket=LAKE_BUCKET, Key=target, Body=payload, ContentType="application/vnd.apache.parquet")
    result["output"] = f"s3://{LAKE_BUCKET}/{target}"
    logger.info("Wrote %s", result)
    return result
