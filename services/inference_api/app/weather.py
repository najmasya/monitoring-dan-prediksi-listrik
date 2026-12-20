"""Load point-in-time Bronze weather features for Indonesia (ID)."""

from __future__ import annotations

import json
import math
import os
import re
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

TEMPERATURE_FEATURE = "temperature_2m_lag_24h"
HUMIDITY_FEATURE = "relative_humidity_2m_lag_24h"
PRECIPITATION_FEATURE = "precipitation_lag_24h"
WEATHER_FEATURES = {
    TEMPERATURE_FEATURE: "temperature_2m",
    HUMIDITY_FEATURE: "relative_humidity_2m",
    PRECIPITATION_FEATURE: "precipitation",
}
MIN_COVERAGE = 0.8


def _finite_number(value: object) -> float | None:
    if type(value) not in (int, float):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def _city_weights() -> dict[str, float]:
    override = os.getenv("WEATHER_CITIES_FILE")
    path = Path(override) if override else (
        Path(__file__).resolve().parent / "../../../config/weather_cities.json"
    ).resolve()
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(catalog, dict) or not catalog:
        raise ValueError("Expected a nonempty weather city catalog")
    weights = {}
    for city, entry in sorted(catalog.items()):
        weight = _finite_number(entry.get("weight")) if isinstance(entry, dict) else None
        if not re.fullmatch(r"[a-z0-9]+(?:[-_][a-z0-9]+)*", city) or weight is None or weight <= 0:
            raise ValueError("Invalid weather city slug or weight")
        weights[city] = weight
    return weights


def _s3_client():
    access_key, secret_key = os.getenv("MINIO_ACCESS_KEY"), os.getenv("MINIO_SECRET_KEY")
    if not access_key or not secret_key:
        raise ValueError("MINIO_ACCESS_KEY and MINIO_SECRET_KEY must be configured")
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=2,
            read_timeout=2,
            retries={"total_max_attempts": 1},
        ),
    )


def _city_weather(s3, bucket: str, city: str, stamp: datetime, cutoff: datetime) -> dict | None:
    event_id = stamp.isoformat().replace("+00:00", "Z").replace("-", "").replace(":", "")
    key = f"bronze/stream/weather/city={city}/date={stamp.date().isoformat()}/{event_id}.json"
    try:
        obj = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "NoSuchKey":
            raise
        hour_prefix = key.rsplit("/", 1)[0] + f"/{stamp.strftime('%Y%m%dT%H')}"
        candidates = [
            item for item in s3.list_objects_v2(Bucket=bucket, Prefix=hour_prefix).get("Contents", [])
            if isinstance(item.get("LastModified"), datetime)
            and item["LastModified"].utcoffset() is not None
            and item["LastModified"] <= cutoff
        ]
        if not candidates:
            return None
        obj = s3.get_object(Bucket=bucket, Key=max(candidates, key=lambda item: item["Key"])["Key"])

    with closing(obj["Body"]) as body:
        modified = obj.get("LastModified")
        if not isinstance(modified, datetime) or modified.utcoffset() is None or modified > cutoff:
            return None
        payload = body.read()

    try:
        event = json.loads(payload)
        if not isinstance(event, dict) or event.get("city") != city:
            return None
        raw_stamp = event.get("datetime")
        if not isinstance(raw_stamp, str):
            return None
        observed = datetime.fromisoformat(raw_stamp)
        if observed.utcoffset() is None:
            return None
        observed = observed.astimezone(timezone.utc)
        if observed.replace(minute=0, second=0, microsecond=0) != stamp:
            return None
    except (ValueError, OverflowError, RecursionError):
        return None
    return event


def load_weather_features(target_ts: datetime, cutoff: datetime, features: list[str]) -> dict[str, float] | None:
    """Return exact 24h-lag weighted features, or None when any feature has low coverage."""
    if target_ts.utcoffset() is None or cutoff.utcoffset() is None:
        raise ValueError("target_ts and cutoff must be timezone-aware")
    if not features or any(feature not in WEATHER_FEATURES for feature in features):
        return None
    stamp = target_ts.astimezone(timezone.utc) - timedelta(hours=24)
    if stamp.minute or stamp.second or stamp.microsecond:
        return None
    cutoff = cutoff.astimezone(timezone.utc)
    weights = _city_weights()
    total_weight = math.fsum(weights.values())
    bucket = os.getenv("LAKE_BUCKET", "lake")
    available = {feature: [] for feature in features}

    with closing(_s3_client()) as s3:
        for city, weight in weights.items():
            event = _city_weather(s3, bucket, city, stamp, cutoff)
            if event is None:
                continue
            for feature in features:
                value = _finite_number(event.get(WEATHER_FEATURES[feature]))
                if value is not None:
                    available[feature].append((weight, value))

    result = {}
    for feature, values in available.items():
        weight_sum = math.fsum(weight for weight, _ in values)
        if weight_sum / total_weight < MIN_COVERAGE:
            return None
        try:
            value = math.fsum((weight / weight_sum) * number for weight, number in values)
        except OverflowError:
            return None
        finite = _finite_number(value)
        if finite is None:
            return None
        result[feature] = finite
    return result


def load_temperature(target_ts: datetime, cutoff: datetime) -> float | None:
    """Return the exact 24h-lag weighted temperature, or None for low coverage.

    Both arguments must be timezone-aware. Off-hour targets are not rounded.
    Storage errors other than an explicit missing key propagate to the caller.
    """
    values = load_weather_features(target_ts, cutoff, [TEMPERATURE_FEATURE])
    return None if values is None else values[TEMPERATURE_FEATURE]
