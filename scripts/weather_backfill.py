"""Write Open-Meteo historical hourly weather to MinIO Bronze.

Run: python scripts/weather_backfill.py --checkpoint
The checkpoint uses metadata on the output objects; no local state is needed.
A different time slice targeting the same city/month replaces that object.
If a window is too recent for the archive, the job stops before it with exit 1.
Uses MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, and LAKE_BUCKET.
Set WEATHER_CITIES_FILE to use a mounted catalog instead of the repo copy.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

LOG = logging.getLogger(__name__)
UTC = timezone.utc
HOUR = timedelta(hours=1)
DEFAULT_START = "2021-11-09T16:00:00Z"
DEFAULT_END = "2026-11-09T15:00:00Z"
CATALOG = Path(__file__).resolve().parents[1] / "config" / "weather_cities.json"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
ARCHIVE_MODEL = "era5"
METRICS = ("temperature_2m", "relative_humidity_2m", "precipitation")
CHECKPOINT_VERSION = 1


def load_cities(slugs):
    path = Path(os.getenv("WEATHER_CITIES_FILE", str(CATALOG)))
    cities = json.loads(path.read_text(encoding="utf-8"))
    unknown = set(slugs or ()) - cities.keys()
    if unknown:
        raise ValueError(f"unknown cities: {', '.join(sorted(unknown))}")
    return [{**cities[slug], "slug": slug} for slug in dict.fromkeys(slugs or cities)]


def minio():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "pipeline"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "change-me-min-8-chars"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    ), os.getenv("LAKE_BUCKET", "lake")


def source_time(value):
    if not isinstance(value, str) or "T" not in value:
        raise ValueError(f"invalid Open-Meteo timestamp: {value!r}")
    stamp = datetime.fromisoformat(value)
    # Open-Meteo returns naive ISO timestamps in the requested timezone (GMT).
    return stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp.astimezone(UTC)


def cli_hour(value):
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is not None:
            stamp = stamp.astimezone(UTC)
            if not (stamp.minute or stamp.second or stamp.microsecond):
                return stamp
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected an ISO 8601 hour with timezone, e.g. 2021-11-09T16:00:00Z")


def month_windows(start, end):
    while start <= end:
        if (start.year, start.month) == (end.year, end.month):
            yield start, end
            return
        month = start.replace(day=1, hour=0)
        next_month = (month + timedelta(days=32)).replace(day=1)
        yield start, next_month - HOUR
        start = next_month


def fetch_weather(session, url, city, *, timeout=60, **query):
    params = {
        "latitude": city["latitude"], "longitude": city["longitude"],
        "timezone": "GMT", "temperature_unit": "celsius", "precipitation_unit": "mm",
        **query,
    }
    for attempt in range(3):
        try:
            with session.get(url, params=params, timeout=(5, timeout)) as response:
                response.raise_for_status()
                return response.json()
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if attempt == 2 or (status not in (408, 429) and not 500 <= status < 600):
                raise
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
        time.sleep(2 ** attempt)


def metric_value(value):
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    return None


def archive_rows(session, city, start, end):
    payload = fetch_weather(
        session, ARCHIVE_URL, city, hourly=",".join(METRICS),
        start_date=start.date().isoformat(), end_date=end.date().isoformat(), models=ARCHIVE_MODEL,
    )
    hourly = payload["hourly"]
    stamps = hourly["time"]
    columns = {}
    for metric in METRICS:
        values = hourly.get(metric)
        if values is not None and (not isinstance(values, list) or len(values) != len(stamps)):
            raise ValueError(f"Open-Meteo returned a misaligned {metric} series")
        columns[metric] = values

    rows = []
    for index, raw_stamp in enumerate(stamps):
        stamp = source_time(raw_stamp)
        if start <= stamp <= end:
            if stamp != start + len(rows) * HOUR:
                raise ValueError(f"missing, duplicate or unordered Open-Meteo hours at {stamp}")
            rows.append({"city": city["slug"], "datetime": stamp, **{
                metric: metric_value(values[index]) if values is not None else None
                for metric, values in columns.items()
            }})
    if len(rows) != (end - start) // HOUR + 1:
        raise ValueError("Open-Meteo did not return every requested hour")
    return rows


def parquet_bytes(rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema([
        pa.field("city", pa.string(), nullable=False),
        pa.field("datetime", pa.timestamp("us", tz="UTC"), nullable=False),
        *(pa.field(metric, pa.float64()) for metric in METRICS),
    ])
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), buffer, compression="snappy")
    return buffer.getvalue()


def backfill_partition(session, s3, bucket, city, start, end, checkpoint):
    key = f"bronze/batch/weather/city={city['slug']}/month={start:%Y-%m}/data.parquet"
    identity = [CHECKPOINT_VERSION, ARCHIVE_URL, ARCHIVE_MODEL, METRICS, city["slug"], city["latitude"],
                city["longitude"], start.isoformat(), end.isoformat()]
    fingerprint = hashlib.sha256(json.dumps(identity).encode("utf-8")).hexdigest()
    metadata = {"weather-checkpoint": fingerprint}
    if checkpoint:
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
                raise
        else:
            if head.get("Metadata", {}).get("weather-checkpoint") == fingerprint:
                LOG.info("Skipping completed s3://%s/%s", bucket, key)
                return

    rows = archive_rows(session, city, start, end)
    s3.put_object(Bucket=bucket, Key=key, Body=parquet_bytes(rows), Metadata=metadata,
                  ContentType="application/vnd.apache.parquet")
    LOG.info("Wrote %d rows to s3://%s/%s", len(rows), bucket, key)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=cli_hour, default=DEFAULT_START,
                        help=f"first inclusive hour (default: {DEFAULT_START})")
    parser.add_argument("--end", type=cli_hour, default=DEFAULT_END,
                        help=f"last inclusive hour (default: {DEFAULT_END})")
    parser.add_argument("--city", action="append", help="city slug; repeat to select multiple (default: all)")
    parser.add_argument("--checkpoint", action="store_true", help="skip objects with matching checkpoint metadata")
    args = parser.parse_args(argv)
    try:
        cities = load_cities(args.city)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.start > args.end:
        parser.error("--start must be no later than --end")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    s3, bucket = minio()
    # Allow five full days for the historical archive to catch up.
    last_ready_day = datetime.now(UTC).date() - timedelta(days=6)
    with requests.Session() as session:
        for start, end in month_windows(args.start, args.end):
            if end.date() > last_ready_day:
                LOG.error("Archive not ready for %s through %s; retry with --checkpoint once available",
                          start.isoformat(), end.isoformat())
                return 1
            for city in cities:
                try:
                    backfill_partition(session, s3, bucket, city, start, end, args.checkpoint)
                except Exception:
                    LOG.exception("Backfill failed for %s, %s", city["slug"], start.strftime("%Y-%m"))
                    return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
