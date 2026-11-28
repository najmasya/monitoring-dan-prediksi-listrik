"""Kumpulan query read-only atas Postgres serving (role ``serving_ro``).

Semua fungsi menerima ``ba`` (zona), ``start``/``end`` opsional (datetime), dan
mengembalikan struktur siap-JSON. Nama tabel/kolom konstan sehingga aman untuk
diinterpolasi; nilai pengguna selalu lewat parameter.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from . import db


def _where(clauses: list[str]) -> str:
    return f" WHERE {' AND '.join(clauses)}" if clauses else ""


def _range_filters(
    ba: str | None, start: datetime | None, end: datetime | None
) -> tuple[list[str], list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if ba:
        clauses.append("ba = %s")
        params.append(ba)
    if start:
        clauses.append("ts_utc >= %s")
        params.append(start)
    if end:
        clauses.append("ts_utc <= %s")
        params.append(end)
    return clauses, params


def _pred_filters(ba: str | None) -> tuple[list[str], list[Any]]:
    if ba:
        return ["input_record_id LIKE %s"], [f"%:{ba}:%"]
    return [], []


def demand(ba: str | None, start: datetime | None, end: datetime | None, limit: int) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    sql = (
        "SELECT ba, ts_utc, demand_mwh FROM serving.demand_hourly"
        f"{_where(clauses)} ORDER BY ts_utc DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def generation_mix(
    ba: str | None,
    start: datetime | None,
    end: datetime | None,
    fuel_type: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    if fuel_type:
        clauses.append("fuel_type = %s")
        params.append(fuel_type)
    sql = (
        "SELECT ba, ts_utc, fuel_type, generation_mwh, is_renewable"
        " FROM serving.generation_mix"
        f"{_where(clauses)} ORDER BY ts_utc DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def forecast_accuracy(
    ba: str | None,
    start: datetime | None,
    end: datetime | None,
    model_version: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    if model_version:
        clauses.append("model_version = %s")
        params.append(model_version)
    sql = (
        "SELECT ba, ts_utc, model_version, actual, predicted, abs_error"
        " FROM serving.forecast_accuracy"
        f"{_where(clauses)} ORDER BY ts_utc DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def latest_predictions(ba: str | None, limit: int) -> list[dict[str, Any]]:
    clauses, params = _pred_filters(ba)
    sql = (
        "SELECT input_record_id, model_version, predicted_at, value, status"
        " FROM stream.fact_prediction"
        f"{_where(clauses)} ORDER BY predicted_at DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def _lag_seconds(latest: datetime | None) -> float | None:
    if latest is None:
        return None
    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - latest).total_seconds()


def freshness(ba: str | None) -> dict[str, Any]:
    d_clauses, d_params = _range_filters(ba, None, None)
    latest_demand = db.query_one(
        "SELECT max(ts_utc) AS latest FROM serving.demand_hourly" f"{_where(d_clauses)}",
        d_params,
    )
    p_clauses, p_params = _pred_filters(ba)
    latest_pred = db.query_one(
        "SELECT max(predicted_at) AS latest FROM stream.fact_prediction" f"{_where(p_clauses)}",
        p_params,
    )
    d_latest = latest_demand["latest"] if latest_demand else None
    p_latest = latest_pred["latest"] if latest_pred else None
    return {
        "demand_latest": d_latest,
        "demand_lag_seconds": _lag_seconds(d_latest),
        "prediction_latest": p_latest,
        "prediction_lag_seconds": _lag_seconds(p_latest),
    }


def kpi_summary(
    ba: str | None, start: datetime | None, end: datetime | None
) -> dict[str, Any]:
    d_clauses, d_params = _range_filters(ba, start, end)
    demand_row = db.query_one(
        "SELECT count(*) AS n, avg(demand_mwh) AS avg_demand,"
        " max(demand_mwh) AS peak_demand, min(demand_mwh) AS min_demand"
        " FROM serving.demand_hourly" f"{_where(d_clauses)}",
        d_params,
    ) or {}

    g_clauses, g_params = _range_filters(ba, start, end)
    gen_row = db.query_one(
        "SELECT coalesce(sum(generation_mwh) FILTER (WHERE is_renewable), 0) AS renewable_mwh,"
        " coalesce(sum(generation_mwh), 0) AS total_mwh"
        " FROM serving.generation_mix" f"{_where(g_clauses)}",
        g_params,
    ) or {}

    f_clauses, f_params = _range_filters(ba, start, end)
    acc_row = db.query_one(
        "SELECT avg(abs_error) AS mae,"
        " avg(CASE WHEN actual IS NOT NULL AND actual <> 0"
        "          THEN abs_error / abs(actual) END) AS mape,"
        " count(*) AS n"
        " FROM serving.forecast_accuracy" f"{_where(f_clauses)}",
        f_params,
    ) or {}

    total = gen_row.get("total_mwh") or 0
    renewable = gen_row.get("renewable_mwh") or 0
    renewable_share = (renewable / total) if total else None

    return {
        "demand": demand_row,
        "generation": {
            "renewable_mwh": renewable,
            "total_mwh": total,
            "renewable_share": renewable_share,
        },
        "accuracy": acc_row,
    }


def renewable_share(
    ba: str | None, start: datetime | None, end: datetime | None
) -> dict[str, Any]:
    clauses, params = _range_filters(ba, start, end)
    row = db.query_one(
        "SELECT coalesce(sum(generation_mwh) FILTER (WHERE is_renewable), 0) AS renewable_mwh,"
        " coalesce(sum(generation_mwh), 0) AS total_mwh,"
        " count(*) AS n"
        " FROM serving.generation_mix" f"{_where(clauses)}",
        params,
    ) or {}
    total = row.get("total_mwh") or 0
    renewable = row.get("renewable_mwh") or 0
    return {
        "renewable_mwh": renewable,
        "total_mwh": total,
        "renewable_share": (renewable / total) if total else None,
        "rows": row.get("n", 0),
    }


def lineage(limit: int) -> list[dict[str, Any]]:
    return db.query_all(
        "SELECT id, source, target, dag_id, run_id, row_count, dq_pass, published_at"
        " FROM meta.lineage ORDER BY published_at DESC LIMIT %s",
        (limit,),
    )


def catalog() -> list[dict[str, Any]]:
    return db.query_all(
        "SELECT table_name, description, owner, updated_at"
        " FROM meta.catalog ORDER BY table_name"
    )


_METADATA_TABLES: list[tuple[str, str]] = [
    ("serving.demand_hourly", "ts_utc"),
    ("serving.generation_mix", "ts_utc"),
    ("serving.forecast_accuracy", "ts_utc"),
    ("stream.fact_prediction", "predicted_at"),
]


def metadata() -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for table, ts_col in _METADATA_TABLES:
        row = db.query_one(
            f"SELECT count(*) AS rows, min({ts_col}) AS min_ts, max({ts_col}) AS max_ts"
            f" FROM {table}"
        ) or {}
        result.append(
            {
                "table": table,
                "rows": row.get("rows", 0),
                "min_ts": row.get("min_ts"),
                "max_ts": row.get("max_ts"),
            }
        )
    return result
