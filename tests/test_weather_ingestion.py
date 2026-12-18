import io
import json
from unittest.mock import Mock

import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from scripts import weather_backfill as backfill
from scripts import weather_stream as stream


def test_catalog_and_default_month_windows():
    cities = backfill.load_cities(None)
    assert {city["slug"]: city["weight"] for city in cities} == {
        "jakarta": .28, "surabaya": .16, "semarang": .14, "denpasar": .04, "medan": .11,
        "palembang": .09, "balikpapan": .05, "pontianak": .03, "makassar": .04,
        "manado": .02, "ambon": .02, "jayapura": .02,
    }
    start = backfill.cli_hour(backfill.DEFAULT_START)
    end = backfill.cli_hour(backfill.DEFAULT_END)
    windows = list(backfill.month_windows(start, end))
    assert len(windows) == 61
    assert windows[0][0].isoformat() == "2021-11-09T16:00:00+00:00"
    assert windows[-1][1].isoformat() == "2026-11-09T15:00:00+00:00"
    for (first, last), (next_first, _) in zip(windows, windows[1:]):
        assert first.month == last.month
        assert last + backfill.HOUR == next_first


def test_backfill_parquet_and_checkpoint(monkeypatch):
    start = backfill.cli_hour("2021-11-09T16:00:00Z")
    end = start + backfill.HOUR
    (city,) = backfill.load_cities(["jakarta"])
    fetch = Mock(return_value={"hourly": {
        "time": ["2021-11-09T15:00", "2021-11-09T16:00", "2021-11-09T17:00", "2021-11-09T18:00"],
        "temperature_2m": [21, 22, None, 24],
        "precipitation": [0, 0, None, 1],
    }})
    monkeypatch.setattr(backfill, "fetch_weather", fetch)
    s3 = Mock()
    s3.head_object.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadObject")

    backfill.backfill_partition(None, s3, "lake", city, start, end, True)
    put = s3.put_object.call_args.kwargs
    assert put["Bucket"] == "lake"
    assert put["Key"] == "bronze/batch/weather/city=jakarta/month=2021-11/data.parquet"
    assert fetch.call_args.kwargs["start_date"] == fetch.call_args.kwargs["end_date"] == "2021-11-09"
    table = pq.read_table(io.BytesIO(put["Body"]))
    assert table.column_names == ["city", "datetime", *backfill.METRICS]
    assert str(table.schema.field("datetime").type) == "timestamp[us, tz=UTC]"
    assert table.to_pydict() == {
        "city": ["jakarta", "jakarta"], "datetime": [start, end],
        "temperature_2m": [22.0, None], "relative_humidity_2m": [None, None], "precipitation": [0.0, None],
    }

    s3.head_object.side_effect = None
    s3.head_object.return_value = {"Metadata": put["Metadata"]}
    backfill.backfill_partition(None, s3, "lake", city, start, end, True)
    s3.put_object.assert_called_once()
    fetch.assert_called_once()
    backfill.backfill_partition(None, s3, "lake", city, start, start, True)
    assert s3.put_object.call_count == 2
    assert s3.put_object.call_args.kwargs["Metadata"] != put["Metadata"]


def test_backfill_rejects_incomplete_source_hours(monkeypatch):
    start = backfill.cli_hour("2021-11-09T16:00:00Z")
    (city,) = backfill.load_cities(["jakarta"])
    monkeypatch.setattr(backfill, "fetch_weather", Mock(return_value={"hourly": {
        "time": ["2021-11-09T16:00"], "temperature_2m": [24],
    }}))
    s3 = Mock()
    with pytest.raises(ValueError, match="every requested hour"):
        backfill.backfill_partition(None, s3, "lake", city, start, start + backfill.HOUR, False)
    s3.put_object.assert_not_called()


def test_backfill_keeps_completed_months_when_archive_lags(monkeypatch):
    frozen = Mock(wraps=backfill.datetime)
    frozen.now.return_value = backfill.cli_hour("2026-05-06T18:00:00Z")
    monkeypatch.setattr(backfill, "datetime", frozen)
    monkeypatch.setattr(backfill, "minio", Mock(return_value=(Mock(), "lake")))
    partition = Mock()
    monkeypatch.setattr(backfill, "backfill_partition", partition)

    assert backfill.main([
        "--city", "jakarta", "--start", "2026-04-30T23:00:00Z", "--end", "2026-05-01T00:00:00Z",
        "--checkpoint",
    ]) == 1
    partition.assert_called_once()
    assert partition.call_args.args[4:] == (
        backfill.cli_hour("2026-04-30T23:00:00Z"), backfill.cli_hour("2026-04-30T23:00:00Z"), True,
    )


def test_stream_event_uses_source_time_and_stable_key(monkeypatch):
    cities = backfill.load_cities(["medan"])
    fetch = Mock(return_value={"current": {
        "time": "2026-02-10T00:15:00+07:00", "temperature_2m": 27, "precipitation": None,
    }})
    monkeypatch.setattr(stream, "fetch_weather", fetch)
    s3 = Mock()
    for _ in range(2):
        assert stream.poll_once(None, s3, "lake", cities, "mock-forecast", 10)
    first, second = [call.kwargs for call in s3.put_object.call_args_list]
    assert first == second
    assert first["Bucket"] == "lake"
    assert first["Key"] == "bronze/stream/weather/city=medan/date=2026-02-09/20260209T171500Z.json"
    assert json.loads(first["Body"]) == {
        "city": "medan", "datetime": "2026-02-09T17:15:00Z", "temperature_2m": 27.0,
        "relative_humidity_2m": None, "precipitation": None,
    }


def test_stream_one_city_failure_does_not_block_other_cities(monkeypatch):
    cities = backfill.load_cities(["jakarta", "medan"])
    monkeypatch.setattr(stream, "fetch_weather", Mock(side_effect=[
        {"current": {"temperature_2m": 27}}, {"current": {"time": "2026-02-10T00:15"}},
    ]))
    s3 = Mock()
    assert not stream.poll_once(None, s3, "lake", cities, "mock-forecast", 10)
    assert json.loads(s3.put_object.call_args.kwargs["Body"])["city"] == "medan"
    s3.put_object.assert_called_once()


def test_stream_records_poll_and_write_metrics(monkeypatch):
    cities = backfill.load_cities(["jakarta", "medan"])
    monkeypatch.setattr(stream, "fetch_weather", Mock(side_effect=[
        {"current": {"time": "2026-02-10T00:15", "temperature_2m": 27}},
        {"current": {"time": "2026-02-10T00:15", "temperature_2m": 28}},
    ]))
    s3 = Mock()
    s3.put_object.side_effect = [None, RuntimeError("MinIO unavailable")]
    success_before = stream.WEATHER_POLL_TOTAL.labels(city="jakarta", status="success")._value.get()
    failure_before = stream.WEATHER_POLL_TOTAL.labels(city="medan", status="failure")._value.get()
    writes_before = stream.WEATHER_WRITE_FAILURES_TOTAL.labels(city="medan")._value.get()
    duration_before = stream.WEATHER_POLL_DURATION_SECONDS.labels(city="jakarta")._sum.get()

    assert not stream.poll_once(None, s3, "lake", cities, "mock-forecast", 10)

    assert stream.WEATHER_POLL_TOTAL.labels(city="jakarta", status="success")._value.get() == success_before + 1
    assert stream.WEATHER_POLL_TOTAL.labels(city="medan", status="failure")._value.get() == failure_before + 1
    assert stream.WEATHER_WRITE_FAILURES_TOTAL.labels(city="medan")._value.get() == writes_before + 1
    assert stream.WEATHER_POLL_DURATION_SECONDS.labels(city="jakarta")._sum.get() >= duration_before
    assert stream.WEATHER_LAST_SUCCESS_TIMESTAMP_SECONDS.labels(city="jakarta")._value.get() > 0


def test_metrics_server_failure_does_not_crash_stream(monkeypatch):
    start = Mock(side_effect=OSError("port already in use"))
    monkeypatch.setattr(stream, "start_http_server", start)

    stream.start_metrics_server(9102)

    start.assert_called_once_with(9102)
