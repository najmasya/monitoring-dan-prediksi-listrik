"""Normalize one UTC date of landed Electricity Maps events into Silver Parquet."""
import json
import logging
import math
import os
import re
from contextlib import closing
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from utils.minio_client import LAKE_BUCKET, get_s3_client

logger = logging.getLogger(__name__)

FUELS = ("coal", "gas", "solar", "hydro", "geothermal", "biomass", "wind", "oil", "nuclear", "unknown")
COMMON_FIELDS = [
    ("event_id", pa.string()),
    ("event_time", pa.timestamp("us", tz="UTC")),
    ("ingest_time", pa.timestamp("us", tz="UTC")),
    ("payload_version", pa.string()),
    ("source", pa.string()),
    ("stream_type", pa.string()),
    ("zone", pa.string()),
    ("unit", pa.string()),
]
TOPIC_FIELDS = {
    "demand": [("total_load_mw", pa.float64())],
    "generation": [
        ("total_generation_mw", pa.float64()),
        ("is_partial", pa.bool_()),
        ("available_sources", pa.list_(pa.string())),
        ("unavailable_sources", pa.list_(pa.string())),
        ("calculation_method", pa.string()),
    ],
    "fuel_generation": [
        ("production", pa.struct([(fuel, pa.float64()) for fuel in FUELS])),
        ("storage", pa.map_(pa.string(), pa.float64())),
        ("flows", pa.map_(pa.string(), pa.float64())),
    ],
}


def _utc(value):
    if not isinstance(value, str):
        raise ValueError("timestamp must be a string")
    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if timestamp.utcoffset() is None:
        raise ValueError("timestamp must include a UTC offset")
    return timestamp.astimezone(timezone.utc)


def _mw(value, *, nonnegative=False):
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value) or (nonnegative and value < 0):
        raise ValueError("invalid MW value")
    return float(value)


def _normalize(topic, event, day):
    if not isinstance(event, dict) or not isinstance(event.get("data"), dict):
        raise ValueError("expected an event with a data object")
    data = event["data"]
    event_time = _utc(event["event_time"])
    if event_time.date() != day or _utc(data["datetime"]) != event_time:
        raise ValueError("event timestamp does not match data.datetime or UTC partition")
    row = {key: event[key] for key in ("event_id", "payload_version", "source", "stream_type")}
    row["zone"] = data["zone"]
    if any(not isinstance(value, str) or not value.strip() for value in row.values()):
        raise ValueError("invalid event metadata")
    if (not row["event_id"].startswith(f"{topic}:{row['zone']}:")
        or event["partition_key"] != row["zone"]):
        raise ValueError("event does not match topic or zone")
    if not re.fullmatch(r"\d+\.\d+\.\d+", row["payload_version"]):
        raise ValueError("invalid payload_version")
    if row["stream_type"] not in {"replay", "simulated_stream", "live_telemetry"}:
        raise ValueError("unknown stream_type")
    if data.get("unit", "MW") != "MW":
        raise ValueError("expected MW")
    row.update(event_time=event_time, ingest_time=_utc(event["ingest_time"]), unit="MW")

    if topic == "demand":
        row["total_load_mw"] = _mw(data["total_load_mw"], nonnegative=True)
    elif topic == "generation":
        row["total_generation_mw"] = _mw(data["total_generation_mw"], nonnegative=True)
        if type(data["is_partial"]) is not bool or not isinstance(data["calculation_method"], str):
            raise ValueError("invalid generation metadata")
        row.update(is_partial=data["is_partial"], calculation_method=data["calculation_method"])
        for field in ("available_sources", "unavailable_sources"):
            values = data[field]
            if not isinstance(values, list) or not all(isinstance(item, str) for item in values):
                raise ValueError(f"invalid {field}")
            row[field] = values
    else:
        production = data["production"]
        if not isinstance(production, dict) or production.keys() != set(FUELS):
            raise ValueError("invalid production fuels")
        row["production"] = {fuel: _mw(production[fuel]) for fuel in FUELS}
        for field in ("storage", "flows"):
            if not isinstance(data[field], dict):
                raise ValueError(f"invalid {field}")
            row[field] = [(key, _mw(value)) for key, value in sorted(data[field].items())]
    return row


def transform_stream_to_silver(event_date: str) -> dict:
    if not isinstance(event_date, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", event_date):
        raise ValueError("date must be YYYY-MM-DD (UTC)")
    day = date.fromisoformat(event_date)
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    results = {}
    outputs = {}
    stream_prefix = os.getenv("BRONZE_STREAM_PREFIX", "").rstrip("/")
    for topic, fields in TOPIC_FIELDS.items():
        prefix = (f"{stream_prefix}/{topic}/date={day}/" if stream_prefix
                  else f"bronze/electricity_maps/stream/{topic}/{day}/")
        counts = results[topic] = dict(files=0, rows=0, duplicates=0, rejected=0, output=None)
        rows = {}
        pages = paginator.paginate(Bucket=LAKE_BUCKET, Prefix=prefix)
        for page in pages:
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".json"):
                    continue
                counts["files"] += 1
                with closing(s3.get_object(Bucket=LAKE_BUCKET, Key=key)["Body"]) as body:
                    payload = body.read()
                try:
                    row = _normalize(topic, json.loads(payload), day)
                except (ValueError, TypeError, KeyError, OverflowError) as exc:
                    counts["rejected"] += 1
                    logger.warning("Rejected %s: %s", key, exc)
                    continue
                event_id = row["event_id"]
                rank = (row["ingest_time"], key)
                if event_id in rows:
                    counts["duplicates"] += 1
                    if rank <= rows[event_id][0]:
                        continue
                rows[event_id] = (rank, row)

        counts["rows"] = len(rows)
        logger.info("Stream %s/%s: %s", topic, day, counts)
        if counts["files"] and not rows:
            raise ValueError(f"No valid events for {topic}/{day}; no Silver partitions written")
        if rows:
            ordered = sorted((row for _, row in rows.values()), key=lambda r: (r["event_time"], r["event_id"]))
            outputs[topic] = pa.Table.from_pylist(ordered, schema=pa.schema(COMMON_FIELDS + fields))

    for topic, table in outputs.items():
        target = f"silver/stream/{topic}/{day}/data.parquet"
        with pa.BufferOutputStream() as buffer:
            pq.write_table(table, buffer)
            payload = buffer.getvalue().to_pybytes()
        s3.put_object(Bucket=LAKE_BUCKET, Key=target, Body=payload, ContentType="application/vnd.apache.parquet")
        results[topic]["output"] = f"s3://{LAKE_BUCKET}/{target}"
        logger.info("Wrote %s", results[topic]["output"])

    return {"date": str(day), "topics": results}
