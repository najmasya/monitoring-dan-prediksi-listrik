"""Bounded read-only queries over single-node Bronze stream JSON."""

from __future__ import annotations

import json
import math
import re
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from typing import Literal

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .config import get_settings
from .schemas import DemandObservation, WeatherObservation

Source = Literal["demand", "weather"]
Observation = DemandObservation | WeatherObservation
LOOKBACK_DAYS = 7  # UTC today and the six preceding dates
MAX_KEYS_PER_DAY = 256
MAX_OBJECT_BYTES = 16 * 1024
ZONE_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_-]*"
CITY_PATTERN = r"[a-z0-9]+(?:[-_][a-z0-9]+)*"
WEATHER_METRICS = ("temperature_2m", "relative_humidity_2m", "precipitation")


class ObservationsUnavailable(Exception):
    pass


def _utc(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Expected timestamp string")
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Expected timestamp with an offset")
    return stamp.astimezone(timezone.utc)


def _number(value: object) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("Expected finite number or null")
    return float(value)


def _decode(payload: bytes, source: Source, location: str, day: date, now: datetime):
    event = json.loads(payload)
    data = event["data"] if source == "demand" else event
    location_field = "zone" if source == "demand" else "city"
    if data[location_field] != location:
        return None
    observed = _utc(data["datetime"])
    if observed.date() != day or observed > now:
        return None
    if source == "demand":
        if (event["partition_key"] != location or _utc(event["event_time"]) != observed
                or data.get("unit", "MW") != "MW"):
            return None
        load = _number(data["total_load_mw"])
        if load is not None and load < 0:
            return None
        return _utc(event["ingest_time"]), DemandObservation(
            observed_at=observed, zone=location, total_load_mw=load,
        )
    return observed, WeatherObservation(
        observed_at=observed, city=location,
        **{metric: _number(data[metric]) for metric in WEATHER_METRICS},
    )


def _read(s3, bucket: str, source: Source, location: str, limit: int,
          topic: str, now: datetime) -> list[Observation]:
    result: list[Observation] = []
    for offset in range(LOOKBACK_DAYS):
        day = now.date() - timedelta(days=offset)
        if source == "demand":
            # Contract event IDs start with `demand:<zone>:` even with a custom Kafka topic.
            prefix = f"bronze/stream/electricity/{topic}/date={day}/demand_{location}_"
        else:
            prefix = f"bronze/stream/weather/city={location}/date={day}/"
        page = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=MAX_KEYS_PER_DAY)
        if page.get("IsTruncated"):
            # A partial ascending S3 page cannot guarantee the newest results.
            raise ObservationsUnavailable("Observation scan limit exceeded")
        rows: dict[datetime, tuple[tuple[datetime, str], Observation]] = {}
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json") or "/" in key[len(prefix):] or obj["Size"] > MAX_OBJECT_BYTES:
                continue
            try:
                response = s3.get_object(Bucket=bucket, Key=key)
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") == "NoSuchKey":
                    continue  # The object disappeared after listing.
                raise
            with closing(response["Body"]) as body:
                payload = body.read(MAX_OBJECT_BYTES + 1)
            if len(payload) > MAX_OBJECT_BYTES:
                continue
            try:
                decoded = _decode(payload, source, location, day, now)
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                continue  # Malformed Bronze JSON is not an observation.
            if decoded is not None:
                revision, row = decoded
                rank = (revision, key)
                if row.observed_at not in rows or rank > rows[row.observed_at][0]:
                    rows[row.observed_at] = (rank, row)

        # Rows must match their UTC date partition, so older days cannot outrank these.
        result.extend(rows[stamp][1] for stamp in sorted(rows, reverse=True)[:limit - len(result)])
        if len(result) == limit:
            break
    return result


def recent(source: Source, location: str, limit: int) -> list[Observation]:
    settings = get_settings()
    if not settings.minio_serving_access_key or not settings.minio_serving_secret_key:
        raise ObservationsUnavailable("Bronze observations are not configured")
    topic = settings.demand_topic
    if source == "demand" and (not re.fullmatch(r"[A-Za-z0-9_.-]+", topic) or topic in (".", "..")):
        raise ObservationsUnavailable("Bronze demand topic is not configured correctly")
    with closing(boto3.client(
        "s3", endpoint_url=settings.minio_endpoint, region_name="us-east-1",
        aws_access_key_id=settings.minio_serving_access_key,
        aws_secret_access_key=settings.minio_serving_secret_key,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      connect_timeout=2, read_timeout=2, retries={"total_max_attempts": 1}),
    )) as s3:
        return _read(s3, settings.lake_bucket, source, location, limit, topic, datetime.now(timezone.utc))
