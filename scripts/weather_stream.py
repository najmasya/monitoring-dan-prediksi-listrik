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

if __package__:
    from .weather_backfill import METRICS, fetch_weather, load_cities, metric_value, minio, source_time
else:
    from weather_backfill import METRICS, fetch_weather, load_cities, metric_value, minio, source_time

LOG = logging.getLogger(__name__)


def poll_once(session, s3, bucket, cities, url, timeout):
    ok = True
    for city in cities:
        slug = city["slug"]
        try:
            current = fetch_weather(session, url, city, timeout=timeout, current=",".join(METRICS))["current"]
            stamp = source_time(current["time"])
            event_time = stamp.isoformat().replace("+00:00", "Z")
            event_id = event_time.replace("-", "").replace(":", "")
            key = f"bronze/stream/weather/city={slug}/date={stamp:%Y-%m-%d}/{event_id}.json"
            event = {"city": slug, "datetime": event_time,
                     **{metric: metric_value(current.get(metric)) for metric in METRICS}}
            s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(event, allow_nan=False).encode("utf-8"),
                          ContentType="application/json")
            LOG.info("Wrote s3://%s/%s", bucket, key)
        except Exception:
            LOG.exception("Weather poll failed for %s", slug)
            ok = False
    return ok


def positive_seconds(value):
    try:
        seconds = int(value)
        if seconds > 0:
            return seconds
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("expected a positive integer")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="poll every selected city once and exit")
    parser.add_argument("--interval-seconds", type=positive_seconds, default=os.getenv("WEATHER_POLL_INTERVAL", "900"),
                        help="seconds to wait between polls (default: WEATHER_POLL_INTERVAL or 900)")
    parser.add_argument("--timeout-seconds", type=positive_seconds, default=os.getenv("WEATHER_POLL_TIMEOUT", "10"),
                        help="HTTP read timeout per attempt (default: WEATHER_POLL_TIMEOUT or 10)")
    parser.add_argument("--city", action="append", help="city slug; repeat to select multiple (default: all)")
    args = parser.parse_args(argv)
    try:
        cities = load_cities(args.city)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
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
