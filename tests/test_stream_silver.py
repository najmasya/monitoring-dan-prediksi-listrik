import importlib
import io
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest


@pytest.fixture
def stream(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
    return importlib.import_module("utils.stream_silver")


def test_stream_partition(stream, monkeypatch):
    day = "2026-12-01"
    observed = f"{day}T08:00:00Z"
    uploaded = {}
    objects = {}
    for topic, data in {
        "demand": {"total_load_mw": 62500},
        "generation": {
            "total_generation_mw": None, "is_partial": True, "available_sources": [],
            "unavailable_sources": ["coal"], "calculation_method": "partial",
        },
        "fuel_generation": {
            "production": {fuel: 0 if fuel == "solar" else None for fuel in stream.FUELS},
            "storage": {"battery_storage": -5}, "flows": {"net_flow": None},
        },
    }.items():
        prefix = f"bronze/electricity_maps/stream/{topic}/{day}/"
        event = {
            "event_id": f"{topic}:ID:test", "event_time": observed, "ingest_time": observed,
            "payload_version": "1.0.0", "source": "test", "stream_type": "replay", "partition_key": "ID",
            "data": {"zone": "ID", "datetime": observed, "unit": "MW", **data},
        }
        objects[prefix + "first.json"] = json.dumps(event).encode()
        if topic == "demand":
            event["ingest_time"] = f"{day}T09:00:00Z"
            event["data"]["total_load_mw"] = 63000
            objects[prefix + "latest.json"] = json.dumps(event).encode()
            event["event_time"] = f"{day}T01:00:00+07:00"
            event["data"]["datetime"] = event["event_time"]
            objects[prefix + "wrong_partition.json"] = json.dumps(event).encode()
            objects[prefix + "invalid.json"] = b"{"

    class S3:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return self

        def paginate(self, *, Bucket, Prefix):
            for key in objects:
                if key.startswith(Prefix):
                    yield {"Contents": [{"Key": key}]}

        def get_object(self, *, Bucket, Key):
            return {"Body": io.BytesIO(objects[Key] if Key in objects else uploaded[Key])}

        def put_object(self, *, Bucket, Key, Body, ContentType):
            uploaded[Key] = Body

    monkeypatch.setattr(stream, "get_s3_client", S3)
    result = stream.transform_stream_to_silver(day)
    assert result["topics"]["demand"] == {
        "files": 4, "rows": 1, "duplicates": 1, "rejected": 2,
        "output": f"s3://{stream.LAKE_BUCKET}/silver/stream/demand/{day}/data.parquet",
    }
    assert stream.transform_stream_to_silver(day) == result
    assert len(uploaded) == 3
    tables = {
        key.split("/")[2]: pq.ParquetFile(io.BytesIO(payload)).read().to_pylist()
        for key, payload in uploaded.items()
    }
    assert tables["demand"][0]["total_load_mw"] == 63000
    assert tables["demand"][0]["unit"] == "MW"
    assert tables["generation"][0]["is_partial"] is True
    assert tables["generation"][0]["total_generation_mw"] is None
    fuel = tables["fuel_generation"][0]
    assert fuel["production"]["coal"] is None
    assert fuel["production"]["solar"] == 0
    assert dict(fuel["storage"])["battery_storage"] == -5
    assert dict(fuel["flows"])["net_flow"] is None

    assert not any(topic["files"] for topic in stream.transform_stream_to_silver("2026-12-02")["topics"].values())
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        stream.transform_stream_to_silver("20261201")

    objects.clear()
    objects[f"bronze/electricity_maps/stream/demand/{day}/invalid.json"] = b"{"
    previous = uploaded.copy()
    with pytest.raises(ValueError, match="No valid events"):
        stream.transform_stream_to_silver(day)
    assert uploaded == previous

    gold = importlib.import_module("utils.stream_gold")
    monkeypatch.setattr(gold, "get_s3_client", S3)
    gold_result = gold.transform_stream_to_gold(result)
    assert gold.transform_stream_to_gold(result) == gold_result
    marts = gold_result["marts"]
    assert {name: info["rows"] for name, info in marts.items()} == {
        "demand_observations": 1, "generation_observations": 1, "generation_by_fuel": 10,
    }
    assert len(uploaded) == 6

    def read_mart(name):
        key = f"gold/stream/marts/{name}/{day}/data.parquet"
        return pq.ParquetFile(io.BytesIO(uploaded[key])).read().to_pylist()

    assert read_mart("demand_observations")[0]["total_load_mw"] == 63000
    assert read_mart("generation_observations")[0]["is_partial"] is True
    fuels = read_mart("generation_by_fuel")
    assert {row["fuel"]: row["generation_mw"] for row in fuels} == {
        fuel: 0 if fuel == "solar" else None for fuel in stream.FUELS
    }
    assert all(row["unit"] == "MW" and row["stream_type"] == "replay" for row in fuels)
    empty = stream.transform_stream_to_silver("2026-12-02")
    assert all(info["output"] is None for info in gold.transform_stream_to_gold(empty)["marts"].values())
    assert len(uploaded) == 6
