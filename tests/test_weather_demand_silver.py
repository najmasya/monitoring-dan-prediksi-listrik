import importlib
import io
import json
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.writes = {}
        self.reads = []

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return self

    def paginate(self, *, Bucket, Prefix):
        for key in reversed(self.objects):
            if key.startswith(Prefix):
                yield {"Contents": [{"Key": key}]}

    def get_object(self, *, Bucket, Key):
        self.reads.append(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, *, Bucket, Key, Body, ContentType):
        assert ContentType == "application/vnd.apache.parquet"
        self.writes[Key] = Body

    def parquet(self, key, rows):
        with pa.BufferOutputStream() as buffer:
            pq.write_table(pa.Table.from_pylist(rows), buffer)
            self.objects[key] = buffer.getvalue().to_pybytes()

    def json(self, key, value):
        self.objects[key] = json.dumps(value).encode()

    def output(self, key):
        return pq.ParquetFile(io.BytesIO(self.writes[key])).read()


@pytest.fixture
def silver(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
    module = importlib.import_module("utils.weather_demand_silver")
    s3 = FakeS3()
    monkeypatch.setattr(module, "get_s3_client", lambda: s3)
    path = tmp_path / "cities.json"
    path.write_text(json.dumps({
        city: {"latitude": 0, "longitude": 110, "weight": weight}
        for city, weight in {"jakarta": 2, "surabaya": 1, "medan": 1}.items()
    }), encoding="utf-8")
    monkeypatch.setenv("WEATHER_CITIES_FILE", str(path))
    monkeypatch.setenv("KAFKA_TOPIC_DEMAND", "demand")
    return module, s3


def demand(timestamp, load, zone="ID"):
    return {"datetime": timestamp, "zone": zone, "total_load_mw": load}


def demand_event(timestamp, load, ingest="2026-12-01T10:00:00Z", zone="ID"):
    return {
        "event_id": f"demand:{zone}:{timestamp.replace(':', '-')}",
        "event_time": timestamp, "ingest_time": ingest, "partition_key": zone,
        "payload_version": "1.0.0", "source": "test", "stream_type": "replay",
        "data": {**demand(timestamp, load, zone), "unit": "MW"},
    }


def weather(city, timestamp, temperature, humidity, precip):
    return {
        "city": city, "datetime": timestamp, "temperature_2m": temperature,
        "relative_humidity_2m": humidity, "precipitation": precip,
    }


def test_combine_batch_and_stream_by_hour(silver, monkeypatch):
    module, s3 = silver
    combined = importlib.import_module("utils.weather_demand_combined")
    monkeypatch.setattr(combined, "get_s3_client", lambda: s3)

    def row(hour, load, *, day=1, month=12):
        return {
            "datetime": datetime(2026, month, day, hour, tzinfo=timezone.utc),
            "zone": "ID", "total_load_mw": load,
            **{metric: 1.0 for metric in module.METRICS},
            **{f"{metric}_coverage": 0.5 for metric in module.METRICS},
        }

    batch = "silver/batch/weather_demand/zone=ID/month=2026-12/data.parquet"
    stream = "silver/stream/weather_demand/zone=ID/date=2026-12-01/data.parquet"
    other = "silver/stream/weather_demand/zone=ID/date=2026-11-01/data.parquet"
    s3.parquet(batch, [row(2, None), row(1, 0)])
    s3.parquet(stream, [row(3, 30), row(2, 20), row(1, 10)])
    s3.parquet(other, [row(1, 10, month=11)])
    inputs = s3.objects.copy()

    result = combined.combine_weather_demand_silver("2026-12")
    key = f"{combined.TARGET}month=2026-12/data.parquet"
    assert result["rows"] == 3
    assert result["partitions"][0]["output"].endswith(key)
    assert set(s3.reads) == {batch, stream}
    assert s3.objects == inputs
    assert set(s3.writes) == {key}
    rows = s3.output(key).to_pylist()
    assert [(r["source"], r["total_load_mw"]) for r in rows] == [("batch", 0), ("stream", 20), ("stream", 30)]
    assert rows[0]["precipitation_hourly_coverage"] == 0.5
    assert rows[0]["precipitation_sample"] is None
    assert rows[1]["precipitation_sample_coverage"] == 0.5
    assert rows[1]["precipitation_hourly"] is None

    assert combined.combine_weather_demand_silver("2026-10") == {"rows": 0, "partitions": []}
    assert set(s3.writes) == {key}
    assert [p["month"] for p in combined.combine_weather_demand_silver()["partitions"]] == ["2026-11", "2026-12"]

    s3.parquet(batch, [row(1, 10), row(1, 20)])
    with pytest.raises(ValueError, match="duplicate Silver hour"):
        combined.combine_weather_demand_silver("2026-12")


def test_batch_partitions_and_coverage(silver):
    module, s3 = silver
    run = "bronze/batch/electricity/batch_parquet/"
    s3.parquet(run + "run=a/data.parquet", [
        demand("2026-12-01T07:00:00Z", 110),
        demand("2026-12-01T07:30:00Z", 120),
        demand("2026-12-01T08:00:00Z", 150),
        demand("2026-12-01T07:55:00Z", 999, "AU"),
        demand("2026-12-01T03:00:00+07:00", 999),  # November in UTC
    ])
    s3.parquet(run + "run=z/data.parquet", [demand("2026-12-01T07:30:00Z", 125)])
    weather_base = "bronze/batch/weather/"
    s3.parquet(weather_base + "city=jakarta/month=2026-12/data.parquet", [
        weather("jakarta", datetime(2026, 12, 1, 7, tzinfo=timezone.utc), 18, 60, 9),
        weather("jakarta", datetime(2026, 12, 1, 7, 45, tzinfo=timezone.utc), 24, None, 3),
        weather("jakarta", datetime(2026, 12, 1, 7, 45, tzinfo=timezone.utc), 26, None, 4),
        weather("jakarta", datetime(2026, 12, 1, 9, tzinfo=timezone.utc), 30, 60, 1),
    ])
    s3.parquet(weather_base + "city=surabaya/month=2026-12/data.parquet", [
        weather("surabaya", "2026-12-01T14:25:00+07:00", 32, 72, 0),
    ])
    decoys = {
        run + "run=a/notes.parquet", run + "run=a/nested/data.parquet", run + "metadata/data.parquet",
        weather_base + "city=jakarta/month=2026-12/copy.parquet",
        weather_base + "city=jakarta/month=2026-11/data.parquet",
        weather_base + "city=unknown/month=2026-12/data.parquet",
        "bronze/electricity_maps/batch_parquet/run=legacy/data.parquet",
    }
    s3.objects.update(dict.fromkeys(decoys, b"not parquet"))

    target = "silver/batch/weather_demand/zone=ID/month=2026-12/data.parquet"
    result = module.transform_weather_demand_to_silver("batch", month="2026-12")
    assert result == {"mode": "batch", "month": "2026-12", "rows": 2, "output": f"s3://{module.LAKE_BUCKET}/{target}"}
    previous = s3.writes.copy()
    assert module.transform_weather_demand_to_silver("batch", date="2026-12") == result
    assert module.transform_weather_demand_to_silver("batch", date="2026-12-17") == result
    assert s3.writes == previous
    assert set(s3.reads).isdisjoint(decoys)
    output = s3.output(target)
    assert output.schema == module.SCHEMA
    first, second = output.to_pylist()
    assert (first["datetime"], first["zone"], first["total_load_mw"]) == (
        datetime(2026, 12, 1, 7, tzinfo=timezone.utc), "ID", 125,
    )
    assert first["temperature_2m"] == pytest.approx(28)
    assert first["temperature_2m_coverage"] == 0.75
    assert first["relative_humidity_2m"] == 72
    assert first["relative_humidity_2m_coverage"] == 0.25
    assert first["precipitation"] == pytest.approx(8 / 3)
    assert first["precipitation_coverage"] == 0.75
    assert second["datetime"] == datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
    assert all(second[metric] is None and second[f"{metric}_coverage"] == 0 for metric in module.METRICS)


def test_stream_uses_consumer_envelope_and_utc_hours(silver):
    module, s3 = silver
    prefix = "bronze/stream/electricity/demand/date=2026-12-01/"
    stamp = "2026-12-02T06:30:00+07:00"
    s3.json(prefix + "a.json", demand_event(stamp, 510, "2026-12-02T00:00:00Z"))
    s3.json(prefix + "z.json", demand_event(stamp, 400))
    s3.json(prefix + "other-zone.json", demand_event(stamp, 1000, zone="AU"))
    s3.json(prefix + "missing-load.json", demand_event("2026-12-01T22:18:00Z", None))
    weather_prefix = "bronze/stream/weather/city=jakarta/date=2026-12-01/"
    s3.json(weather_prefix + "a.json", weather("jakarta", "2026-12-01T23:45:00Z", 26, 60, 1))
    s3.json(weather_prefix + "b.json", weather("jakarta", "2026-12-02T06:45:00+07:00", 28, 62, 2))
    s3.json(weather_prefix + "z-older.json", weather("jakarta", "2026-12-01T23:30:00Z", 24, 58, 3))
    s3.objects[prefix + "nested/ignored.json"] = b"{"
    s3.objects[weather_prefix + "ignored.jsonl"] = b"{"
    s3.objects["bronze/stream/electricity/generation/date=2026-12-01/ignored.json"] = b"{"

    assert module.transform_weather_demand_to_silver("stream", date="2026-12-01")["rows"] == 2
    target = "silver/stream/weather_demand/zone=ID/date=2026-12-01/data.parquet"
    first, second = s3.output(target).to_pylist()
    assert first["datetime"].hour == 22 and first["total_load_mw"] is None
    assert second["datetime"] == datetime(2026, 12, 1, 23, tzinfo=timezone.utc)
    assert (second["total_load_mw"], second["temperature_2m"], second["temperature_2m_coverage"]) == (510, 28, 0.5)
    previous = s3.writes.copy()
    s3.json(weather_prefix + "wrong-day.json", weather("jakarta", "2026-12-02T00:00:00Z", 29, 65, 1))
    with pytest.raises(ValueError, match="wrong-day.json.*UTC time partition"):
        module.transform_weather_demand_to_silver("stream", date="2026-12-01")
    assert module.transform_weather_demand_to_silver("stream", date="2026-12-02")["output"] is None
    assert s3.writes == previous


@pytest.mark.parametrize("mode, params", [
    ("unknown", {"date": "2026-12-01"}),
    ("stream", {"date": "2026-12"}),
    ("stream", {"date": "2026-02-29"}),
    ("stream", {"date": "2026-12-01", "month": "2026-12"}),
    ("batch", {}),
    ("batch", {"date": "2026-12", "month": "2026-12"}),
    ("batch", {"month": "2026-13"}),
    ("batch", {"month": "2026-12-01"}),
    ("batch", {"date": "2026-02-30"}),
    ("batch", {"date": "2026-12/nested"}),
])
def test_invalid_parameters_fail_before_storage(silver, monkeypatch, mode, params):
    module, _ = silver

    def unexpected_storage():
        pytest.fail("invalid parameters should fail before storage")

    monkeypatch.setattr(module, "get_s3_client", unexpected_storage)
    with pytest.raises(ValueError):
        module.transform_weather_demand_to_silver(mode, **params)


def test_manual_dag_wires_parameters(silver, monkeypatch):
    pytest.importorskip("airflow.decorators")
    module, _ = silver
    definition = importlib.import_module("weather_demand_to_silver")
    dag = definition.weather_demand_to_silver_dag
    assert dag.dag_id == "weather_demand_to_silver"
    assert dag.schedule_interval is None
    assert dag.max_active_runs == 1
    assert set(dag.params) == {"mode", "date", "month"}
    assert dag.params.get_param("mode").schema["enum"] == ["batch", "stream"]
    params = {"mode": "batch", "date": None, "month": "2026-12"}
    monkeypatch.setattr(definition, "get_current_context", lambda: {"params": params})
    monkeypatch.setattr(module, "transform_weather_demand_to_silver", lambda mode, **kwargs: {"mode": mode, **kwargs})
    assert dag.get_task("bronze_to_silver").python_callable() == params
