import io
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, call

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from services.inference_api.app import weather


SOURCE = datetime.fromisoformat("2026-01-31T18:00:00Z")
TARGET = datetime.fromisoformat("2026-02-02T01:00:00+07:00")
CUTOFF = datetime.fromisoformat("2026-02-01T17:00:00Z")
CITIES = (
    "ambon", "balikpapan", "denpasar", "jakarta", "jayapura", "makassar",
    "manado", "medan", "palembang", "pontianak", "semarang", "surabaya",
)


def s3_error(code):
    return ClientError({"Error": {"Code": code}}, "GetObject")


class Bronze:
    def __init__(self):
        self.objects = {}
        self.client = Mock(spec=["get_object", "list_objects_v2", "close"])
        self.client.get_object.side_effect = self.get_object
        self.client.list_objects_v2.side_effect = self.list_objects_v2

    def get_object(self, *, Bucket, Key):
        obj = self.objects.get(Key)
        if obj is None:
            raise s3_error("NoSuchKey")
        if isinstance(obj, Exception):
            raise obj
        return obj

    def list_objects_v2(self, *, Bucket, Prefix):
        return {"Contents": [
            {"Key": key, "LastModified": obj["LastModified"]}
            for key, obj in self.objects.items()
            if key.startswith(Prefix) and not isinstance(obj, Exception)
        ]}

    @staticmethod
    def key(city):
        return f"bronze/stream/weather/city={city}/date=2026-01-31/20260131T180000Z.json"

    def put(self, city, *, value=20, modified=CUTOFF, payload=None, key=None, **fields):
        event = {"city": city, "datetime": SOURCE.isoformat().replace("+00:00", "Z"),
                 "temperature_2m": value, **fields}
        body = io.BytesIO(json.dumps(event).encode() if payload is None else payload)
        self.objects[key or self.key(city)] = {"LastModified": modified, "Body": body}
        return body


@pytest.fixture
def bronze(monkeypatch):
    monkeypatch.delenv("WEATHER_CITIES_FILE", raising=False)
    monkeypatch.setenv("MINIO_ENDPOINT", "http://example.invalid:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "test-access")
    monkeypatch.setenv("MINIO_SECRET_KEY", "test-secret")
    monkeypatch.setenv("LAKE_BUCKET", "weather-lake")
    bronze = Bronze()
    bronze.factory = Mock(return_value=bronze.client)
    monkeypatch.setattr(weather.boto3, "client", bronze.factory)
    return bronze


def test_exact_keys_and_weighted_mean_at_coverage_threshold(bronze):
    # Surabaya and Denpasar are absent: together they hold exactly 20% of the weight.
    for city in set(CITIES) - {"surabaya", "denpasar"}:
        bronze.put(city, value=30 if city == "jakarta" else 20)

    assert weather.TEMPERATURE_FEATURE == "temperature_2m_lag_24h"
    assert weather.load_temperature(TARGET, CUTOFF) == pytest.approx(23.5)
    assert bronze.client.get_object.call_args_list == [
        call(Bucket="weather-lake", Key=bronze.key(city)) for city in CITIES
    ]
    assert all(obj["Body"].closed for obj in bronze.objects.values())
    bronze.client.close.assert_called_once()

    args, kwargs = bronze.factory.call_args
    assert args == ("s3",)
    assert kwargs["endpoint_url"] == "http://example.invalid:9000"
    assert kwargs["aws_access_key_id"] == "test-access"
    assert kwargs["aws_secret_access_key"] == "test-secret"
    assert kwargs["config"].s3["addressing_style"] == "path"
    assert 0 < kwargs["config"].connect_timeout <= 5
    assert 0 < kwargs["config"].read_timeout <= 5
    assert kwargs["config"].retries["total_max_attempts"] == 1


def test_loads_temperature_and_humidity_from_each_object_once(bronze):
    for city in set(CITIES) - {"surabaya", "denpasar"}:
        bronze.put(city, value=30 if city == "jakarta" else 20,
                   relative_humidity_2m=80 if city == "jakarta" else 60)

    result = weather.load_weather_features(
        TARGET, CUTOFF, [weather.TEMPERATURE_FEATURE, weather.HUMIDITY_FEATURE],
    )

    assert result == {
        weather.TEMPERATURE_FEATURE: pytest.approx(23.5),
        weather.HUMIDITY_FEATURE: pytest.approx(67.0),
    }
    assert bronze.client.get_object.call_count == len(CITIES)


def test_uses_latest_observation_within_source_hour(bronze, monkeypatch, tmp_path):
    catalog = tmp_path / "cities.json"
    catalog.write_text('{"jakarta": {"weight": 1}}', encoding="utf-8")
    monkeypatch.setenv("WEATHER_CITIES_FILE", str(catalog))
    prefix = "bronze/stream/weather/city=jakarta/date=2026-01-31/"
    for minute, value in (("05", 20), ("15", 30)):
        observed = SOURCE.replace(minute=int(minute))
        payload = json.dumps({
            "city": "jakarta", "datetime": observed.isoformat().replace("+00:00", "Z"),
            "temperature_2m": value,
        }).encode()
        bronze.put("jakarta", payload=payload, key=f"{prefix}20260131T18{minute}00Z.json")

    assert weather.load_temperature(TARGET, CUTOFF) == 30
    bronze.client.list_objects_v2.assert_called_once()


@pytest.mark.parametrize("invalid", [
    {"modified": CUTOFF + timedelta(microseconds=1)},
    {"modified": None},
    {"modified": CUTOFF.replace(tzinfo=None)},
    {"datetime": "2026-01-31T18:00:00"},
    {"datetime": "not-a-timestamp"},
    {"payload": b'{"city":"medan","datetime":"2026-01-31T18:00:00Z","temperature_2m":20}'},
    {"payload": b"not-json"},
    {"payload": b"[]"},
    {"value": "20"},
    {"value": True},
    {"value": None},
    {"value": float("nan")},
    {"value": float("inf")},
    {"value": 10**400},
])
def test_invalid_city_record_does_not_count_toward_coverage(bronze, invalid):
    for city in set(CITIES) - {"surabaya", "denpasar", "jakarta"}:
        bronze.put(city)
    invalid_body = bronze.put("jakarta", **invalid)

    assert weather.load_temperature(TARGET, CUTOFF) is None
    assert invalid_body.closed


def test_off_hour_target_does_not_query_storage(bronze):
    assert weather.load_temperature(TARGET + timedelta(minutes=15), CUTOFF) is None
    bronze.factory.assert_not_called()


@pytest.mark.parametrize("failure", [
    s3_error("NoSuchBucket"), s3_error("AccessDenied"), s3_error("InternalError"),
    ReadTimeoutError(endpoint_url="http://example.invalid"),
])
def test_storage_errors_propagate(bronze, failure):
    bronze.objects[bronze.key("jakarta")] = failure

    with pytest.raises(type(failure)) as raised:
        weather.load_temperature(TARGET, CUTOFF)
    assert raised.value is failure
    bronze.client.close.assert_called_once()


def test_body_read_failure_propagates_and_closes_body(bronze):
    body = Mock(spec=["read", "close"])
    body.read.side_effect = ReadTimeoutError(endpoint_url="http://example.invalid")
    bronze.objects[bronze.key("jakarta")] = {"LastModified": CUTOFF, "Body": body}

    with pytest.raises(ReadTimeoutError):
        weather.load_temperature(TARGET, CUTOFF)
    body.close.assert_called_once()
    bronze.client.close.assert_called_once()


def test_catalog_override_uses_weights_not_city_count(bronze, monkeypatch, tmp_path):
    catalog = tmp_path / "cities.json"
    catalog.write_text('{"jakarta": {"weight": 8}, "medan": {"weight": 2}}', encoding="utf-8")
    monkeypatch.setenv("WEATHER_CITIES_FILE", str(catalog))
    bronze.put("jakarta", value=0)

    assert weather.load_temperature(TARGET, CUTOFF) == 0.0
    assert bronze.client.get_object.call_args_list == [
        call(Bucket="weather-lake", Key=bronze.key(city)) for city in ("jakarta", "medan")
    ]
