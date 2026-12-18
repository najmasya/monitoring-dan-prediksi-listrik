"""Poll Open-Meteo current conditions and persist city events to MinIO Bronze.

Run once: python scripts/weather_stream.py --once
Run continuously: python scripts/weather_stream.py --interval-seconds 900
Uses MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, and LAKE_BUCKET.
Set WEATHER_CITIES_FILE to use a mounted catalog instead of the repo copy.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time

import requests
from prometheus_client import Counter, Gauge, Histogram, start_http_server

if __package__:
    from .weather_backfill import METRICS, fetch_weather, load_cities, metric_value, minio, source_time
else:
    from weather_backfill import METRICS, fetch_weather, load_cities, metric_value, minio, source_time

LOG = logging.getLogger(__name__)

WEATHER_POLL_TOTAL = Counter(
    "weather_poll_total", "Weather polling attempts by result", ("city", "status")
)
WEATHER_POLL_DURATION_SECONDS = Histogram(
    "weather_poll_duration_seconds", "Weather polling duration in seconds", ("city",)
)
WEATHER_LAST_SUCCESS_TIMESTAMP_SECONDS = Gauge(
    "weather_last_success_timestamp_seconds", "Unix timestamp of the last successful weather write", ("city",)
)
WEATHER_WRITE_FAILURES_TOTAL = Counter(
    "weather_write_failures_total", "Failed weather writes to object storage", ("city",)
)


def poll_once(session, s3, bucket, cities, url, timeout):
    ok = True
    for city in cities:
        slug = city["slug"]
        started = time.perf_counter()
        try:
            current = fetch_weather(session, url, city, timeout=timeout, current=",".join(METRICS))["current"]
            stamp = source_time(current["time"])
            event_time = stamp.isoformat().replace("+00:00", "Z")
            event_id = event_time.replace("-", "").replace(":", "")
            key = f"bronze/stream/weather/city={slug}/date={stamp:%Y-%m-%d}/{event_id}.json"
            event = {"city": slug, "datetime": event_time,
                     **{metric: metric_value(current.get(metric)) for metric in METRICS}}
            body = json.dumps(event, allow_nan=False).encode("utf-8")
            try:
                s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
            except Exception:
                WEATHER_WRITE_FAILURES_TOTAL.labels(city=slug).inc()
                raise
            WEATHER_POLL_TOTAL.labels(city=slug, status="success").inc()
            WEATHER_LAST_SUCCESS_TIMESTAMP_SECONDS.labels(city=slug).set_to_current_time()
            LOG.info("Wrote s3://%s/%s", bucket, key)
        except Exception:
            WEATHER_POLL_TOTAL.labels(city=slug, status="failure").inc()
            LOG.exception("Weather poll failed for %s", slug)
            ok = False
        finally:
            WEATHER_POLL_DURATION_SECONDS.labels(city=slug).observe(time.perf_counter() - started)
    return ok


def positive_seconds(value):
    try:
        seconds = int(value)
        if seconds > 0:
            return seconds
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected a positive integer")


def start_metrics_server(port):
    try:
        start_http_server(port)
    except Exception:
        LOG.exception("Could not start weather metrics server on port %s; continuing without it", port)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="poll every selected city once and exit")
    parser.add_argument("--interval-seconds", type=positive_seconds, default=os.getenv("WEATHER_POLL_INTERVAL", "900"),
                        help="seconds to wait between polls (default: WEATHER_POLL_INTERVAL or 900)")
    parser.add_argument("--timeout-seconds", type=positive_seconds, default=os.getenv("WEATHER_POLL_TIMEOUT", "10"),
                        help="HTTP read timeout per attempt (default: WEATHER_POLL_TIMEOUT or 10)")
    parser.add_argument("--metrics-port", type=positive_seconds, default=os.getenv("WEATHER_METRICS_PORT", "9102"),
                        help="Prometheus metrics port (default: WEATHER_METRICS_PORT or 9102)")
    parser.add_argument("--city", action="append", help="city slug; repeat to select multiple (default: all)")
    args = parser.parse_args(argv)
    try:
        cities = load_cities(args.city)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    start_metrics_server(args.metrics_port)
    url = os.getenv("OPEN_METEO_BASE_URL", "https://api.open-meteo.com/v1").rstrip("/") + "/forecast"
    s3, bucket = minio()
    try:
        with requests.Session() as session:
            while True:
                ok = poll_once(session, s3, bucket, cities, url, args.timeout_seconds)
                if args.once:
                    return 0 if ok else 1
                time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
