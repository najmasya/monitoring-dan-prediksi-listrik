import importlib
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def writer(monkeypatch):
    dags = Path(__file__).resolve().parents[1] / "airflow" / "dags"
    monkeypatch.syspath_prepend(str(dags))
    sys.modules.pop("utils.postgres_writer", None)
    return importlib.import_module("utils.postgres_writer")


class DuckResult:
    description = [(name,) for name in (
        "ba", "date", "predicted_avg_demand_mw", "predicted_peak_demand_mw",
        "avg_model_name", "avg_model_version",
        "peak_model_name", "peak_model_version", "predicted_at", "status",
    )]

    def __init__(self, row):
        self.row = row

    def execute(self, sql, params):
        assert sql == "SELECT * FROM read_parquet(?)"
        assert params[0].startswith("s3://")
        return self

    def fetchall(self):
        return [self.row]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass


def artifact(average=100.0, peak=130.0):
    return DuckResult((
        "ID", date(2026, 12, 22), average, peak, "average-model", "7",
        "peak-model", "3", "2026-12-18T01:00:00Z", "success",
    ))


def test_reader_derives_energy_and_wib_boundaries(writer, monkeypatch):
    monkeypatch.setattr(writer, "get_duckdb_con", lambda: artifact())
    daily = writer._read_periodic_forecast("daily")[0]
    weekly = writer._read_periodic_forecast("weekly")[0]
    assert daily[4:7] == (100.0, 2400.0, 130.0)
    assert weekly[4:7] == (100.0, 16800.0, 130.0)
    assert daily[2].utcoffset().total_seconds() == 7 * 3600
    assert (daily[3] - daily[2]).days == 1
    assert (weekly[3] - weekly[2]).days == 7


def test_publisher_validates_both_files_before_opening_postgres(writer, monkeypatch):
    artifacts = iter([artifact(), artifact(peak=90.0)])
    monkeypatch.setattr(writer, "get_duckdb_con", lambda: next(artifacts))
    monkeypatch.setattr(writer, "get_pg_connection", lambda: pytest.fail("must not connect"))
    with pytest.raises(ValueError, match="peak"):
        writer.publish_periodic_forecasts_to_postgres()


def test_publisher_upserts_both_horizons_atomically(writer, monkeypatch):
    artifacts = iter([artifact(), artifact(average=200.0, peak=250.0)])
    monkeypatch.setattr(writer, "get_duckdb_con", lambda: next(artifacts))
    batches = []
    monkeypatch.setattr(writer, "execute_batch", lambda cur, sql, rows, page_size: batches.append((sql, rows)))

    class Context:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def cursor(self):
            return self

    connection = Context()
    monkeypatch.setattr(writer, "get_pg_connection", lambda: connection)
    result = writer.publish_periodic_forecasts_to_postgres()
    assert result == {"status": "published", "daily": 1, "weekly": 1, "total_published": 2}
    assert len(batches) == 2
    assert "ON CONFLICT (horizon, ba, period_start_wib)" in batches[0][0]
    assert batches[0][1][0][0] == "daily"
    assert batches[1][1][0][0] == "weekly"
