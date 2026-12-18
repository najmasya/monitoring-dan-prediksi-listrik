import io
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

from services.producer.app.contract import build_demand_event
from services.serving_api.app import observations
from services.serving_api.app.main import app

DEMAND = "bronze/stream/electricity/custom-demand/date="
WEATHER = "bronze/stream/weather/city=medan/date="


class Bronze:
    def __init__(self):
        self.objects = {}
        self.lists = []
        self.gets = []
        self.closed = False

    def list_objects_v2(self, *, Bucket, Prefix, MaxKeys):
        assert Bucket == "test-lake"
        assert MaxKeys == observations.MAX_KEYS_PER_DAY
        self.lists.append(Prefix)
        keys = sorted(key for key in self.objects if key.startswith(Prefix))
        return {"IsTruncated": len(keys) > MaxKeys,
                "Contents": [{"Key": key, "Size": len(self.objects[key])} for key in keys[:MaxKeys]]}

    def get_object(self, *, Bucket, Key):
        assert Bucket == "test-lake"
        self.gets.append(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def close(self):
        self.closed = True

    def json(self, key, row):
        self.objects[key] = json.dumps(row).encode()

    def demand(self, stamp, load, *, zone="ID", suffix="", ingest="2026-12-15T12:00:00Z"):
        event = build_demand_event(zone, stamp, load, ingest_time=ingest)
        name = event["event_id"].replace(":", "_")
        self.json(f'{DEMAND}{event["event_time"][:10]}/{name}{suffix}.json', event)


@pytest.fixture
def serving(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return cls(2026, 12, 15, 12, tzinfo=timezone.utc).astimezone(tz)

    storage = Bronze()
    settings = SimpleNamespace(minio_serving_access_key="reader", minio_serving_secret_key="reader-secret",
                               lake_bucket="test-lake", demand_topic="custom-demand", minio_endpoint="http://minio:9000")

    def client(service, **kwargs):
        assert service == "s3"
        assert kwargs["aws_access_key_id"] == "reader"
        assert kwargs["aws_secret_access_key"] == "reader-secret"
        return storage

    monkeypatch.setattr(observations, "datetime", Clock)
    monkeypatch.setattr(observations, "get_settings", lambda: settings)
    monkeypatch.setattr(observations.boto3, "client", client)
    with TestClient(app) as api:
        yield api, storage, settings


def test_demand_filters_sorts_deduplicates_and_crosses_utc_midnight(serving):
    api, s3, _ = serving
    s3.demand("2026-12-15T03:15:00Z", 90, suffix="-old", ingest="2026-12-15T03:30:00Z")
    s3.demand("2026-12-15T10:15:00+07:00", 0, ingest="2026-12-15T03:40:00Z")
    s3.demand("2026-12-15T03:10:00Z", 33, zone="ID-NORTH")
    s3.demand("2026-12-15T03:10:00Z", 34, zone="ID_NORTH")  # matches key prefix, not payload zone
    s3.demand("2026-12-15T20:00:00Z", 99)  # future
    s3.demand("2026-12-15T00:30:00+07:00", None)
    s3.demand("2026-12-13T23:00:00Z", 12)
    s3.objects[f"{DEMAND}2026-12-15/demand_ID_bad.json"] = b"{"  # malformed JSON
    s3.objects[f"{DEMAND}2026-12-15/demand_ID_oversized.json"] = b" " * (observations.MAX_OBJECT_BYTES + 1)

    response = api.get("/observations?source=demand&location=ID&limit=2")
    assert response.status_code == 200
    assert response.json() == [
        {"observed_at": "2026-12-15T03:15:00Z", "zone": "ID", "total_load_mw": 0.0},
        {"observed_at": "2026-12-14T17:30:00Z", "zone": "ID", "total_load_mw": None},
    ]
    assert s3.lists == [f"{DEMAND}{day}/demand_ID_" for day in ("2026-12-15", "2026-12-14")]
    assert all("ID-NORTH" not in key and "oversized" not in key for key in s3.gets)
    assert s3.closed


def test_weather_uses_city_prefix_and_payload_timestamp(serving):
    api, s3, _ = serving
    for name, city, stamp, temperature in [
        ("a", "medan", "2026-12-15T05:30:00Z", 28),
        ("z-copy", "medan", "2026-12-15T12:30:00+07:00", 29),
        ("z-older", "medan", "2026-12-15T05:15:00Z", 27),
        ("wrong-city", "jakarta", "2026-12-15T06:00:00Z", 40),
        ("wrong-partition", "medan", "2026-12-14T06:00:00Z", 40),
        ("invalid-metric", "medan", "2026-12-15T06:00:00Z", float("nan")),
    ]:
        s3.json(f"{WEATHER}2026-12-15/{name}.json", {"city": city, "datetime": stamp,
                "temperature_2m": temperature, "relative_humidity_2m": None, "precipitation": 0})
    s3.json("bronze/stream/weather/city=jakarta/date=2026-12-15/a.json", {})
    response = api.get("/observations?source=weather&location=medan&limit=2")
    assert response.status_code == 200
    assert response.json() == [
        {"observed_at": "2026-12-15T05:30:00Z", "city": "medan", "temperature_2m": 29.0,
         "relative_humidity_2m": None, "precipitation": 0.0},
        {"observed_at": "2026-12-15T05:15:00Z", "city": "medan", "temperature_2m": 27.0,
         "relative_humidity_2m": None, "precipitation": 0.0},
    ]
    assert s3.lists == [f"{WEATHER}2026-12-15/"]
    assert all(key.startswith(WEATHER) for key in s3.gets)


def test_empty_results_stop_at_seven_utc_dates(serving):
    api, s3, _ = serving
    s3.demand("2026-12-08T23:59:00Z", 1)
    response = api.get("/observations?source=demand&location=ID")
    assert response.status_code == 200
    assert response.json() == []
    assert s3.lists == [f"{DEMAND}2026-12-{day:02d}/demand_ID_" for day in range(15, 8, -1)]
    assert s3.gets == []


@pytest.mark.parametrize("params", ["source=wind&location=ID", "source=demand", "location=ID",
                                   "source=weather&location=../medan", "source=weather&location=Medan",
                                   "source=demand&location=ID&limit=0", "source=demand&location=ID&limit=201"])
def test_invalid_query_does_not_touch_storage(serving, params):
    api, s3, _ = serving
    assert api.get(f"/observations?{params}").status_code == 422
    assert s3.lists == []


def test_scan_overflow_does_not_return_arbitrary_subset(serving):
    api, s3, _ = serving
    for index in range(observations.MAX_KEYS_PER_DAY + 1):
        s3.objects[f"{WEATHER}2026-12-15/{index}.json"] = b"{}"
    response = api.get("/observations?source=weather&location=medan&limit=1")
    assert response.status_code == 503
    assert len(s3.lists) == 1 and s3.gets == [] and s3.closed


def test_unconfigured_and_denied_storage_returns_503(serving, monkeypatch):
    api, s3, settings = serving
    settings.minio_serving_secret_key = ""
    url = "/observations?source=weather&location=medan"
    assert api.get(url).status_code == 503
    assert not s3.closed
    settings.minio_serving_secret_key = "reader-secret"

    def denied(**_):
        raise ClientError({"Error": {"Code": "AccessDenied", "Message": "private detail"}}, "ListObjectsV2")

    monkeypatch.setattr(s3, "list_objects_v2", denied)
    response = api.get(url)
    assert response.status_code == 503
    assert response.json() == {"detail": "Bronze storage unavailable"}
    assert s3.closed
