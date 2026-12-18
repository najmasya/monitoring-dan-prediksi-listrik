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


def _prediction_filters(
    ba: str | None,
    status: str | None,
    model_version: str | None,
    start: datetime | None,
    end: datetime | None,
) -> tuple[list[str], list[Any]]:
    clauses, params = _pred_filters(ba)
    if status:
        clauses.append("status = %s")
        params.append(status)
    if model_version:
        clauses.append("model_version = %s")
        params.append(model_version)
    if start:
        clauses.append("coalesce(event_ts, predicted_at) >= %s")
        params.append(start)
    if end:
        clauses.append("coalesce(event_ts, predicted_at) <= %s")
        params.append(end)
    return clauses, params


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


_PERIODIC_COLUMNS = (
    "horizon, ba, period_start_wib, period_end_wib, predicted_average_mw,"
    " predicted_total_mwh, predicted_peak_mw, avg_model_name, avg_model_version,"
    " peak_model_name, peak_model_version, generated_at, status"
)


def _periodic_filters(horizon: str | None, ba: str | None) -> tuple[list[str], list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if horizon:
        clauses.append("horizon = %s")
        params.append(horizon)
    if ba:
        clauses.append("ba = %s")
        params.append(ba)
    return clauses, params


def periodic_forecasts(horizon: str | None, ba: str | None, limit: int) -> list[dict[str, Any]]:
    clauses, params = _periodic_filters(horizon, ba)
    sql = (
        f"SELECT {_PERIODIC_COLUMNS} FROM serving.demand_forecast_periodic"
        f"{_where(clauses)} ORDER BY period_start_wib DESC, ba, horizon LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def latest_periodic_forecasts(horizon: str | None, ba: str | None) -> list[dict[str, Any]]:
    clauses, params = _periodic_filters(horizon, ba)
    sql = (
        f"SELECT DISTINCT ON (horizon, ba) {_PERIODIC_COLUMNS}"
        " FROM serving.demand_forecast_periodic"
        f"{_where(clauses)}"
        " ORDER BY horizon, ba, period_start_wib DESC, generated_at DESC"
    )
    return db.query_all(sql, params)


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


def dimensions() -> dict[str, Any]:
    zones = db.query_all(
        "SELECT ba, count(*) AS rows, min(ts_utc) AS min_ts, max(ts_utc) AS max_ts"
        " FROM serving.demand_hourly GROUP BY ba ORDER BY ba"
    )
    fuels = db.query_all(
        "SELECT fuel_type, bool_or(is_renewable) AS is_renewable, count(*) AS rows,"
        " sum(generation_mwh) AS total_mwh"
        " FROM serving.generation_mix GROUP BY fuel_type ORDER BY fuel_type"
    )
    models = db.query_all(
        "SELECT model_version AS model, 'stream' AS source, count(*) AS rows,"
        " min(predicted_at) AS min_ts, max(predicted_at) AS max_ts"
        " FROM stream.fact_prediction GROUP BY model_version"
        " UNION ALL"
        " SELECT model_version AS model, 'batch' AS source, count(*) AS rows,"
        " min(ts_utc) AS min_ts, max(ts_utc) AS max_ts"
        " FROM serving.forecast_accuracy GROUP BY model_version"
        " ORDER BY model"
    )
    demand_range = db.query_one(
        "SELECT min(ts_utc) AS min_ts, max(ts_utc) AS max_ts, count(*) AS rows"
        " FROM serving.demand_hourly"
    ) or {}
    prediction_range = db.query_one(
        "SELECT min(coalesce(event_ts, predicted_at)) AS min_ts,"
        " max(coalesce(event_ts, predicted_at)) AS max_ts, count(*) AS rows"
        " FROM stream.fact_prediction"
    ) or {}
    return {
        "zones": zones,
        "fuels": fuels,
        "models": models,
        "demand_range": demand_range,
        "prediction_range": prediction_range,
    }


def demand_profile(
    ba: str | None, start: datetime | None, end: datetime | None
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    clauses.append("demand_mwh IS NOT NULL")
    sql = (
        "SELECT extract(hour FROM ts_utc)::int AS hour,"
        " CASE WHEN extract(isodow FROM ts_utc) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type,"
        " count(*) AS n, avg(demand_mwh) AS avg_demand, max(demand_mwh) AS peak_demand,"
        " min(demand_mwh) AS min_demand"
        " FROM serving.demand_hourly"
        f"{_where(clauses)} GROUP BY 1, 2 ORDER BY 1, 2"
    )
    return db.query_all(sql, params)


def demand_coverage(
    ba: str | None, start: datetime | None, end: datetime | None
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    filtered = (
        "SELECT ts_utc FROM serving.demand_hourly"
        f"{_where(clauses)}"
    )
    sql = (
        "WITH filtered AS (" + filtered + "),"
        " bounds AS (SELECT min(ts_utc) AS lo, max(ts_utc) AS hi FROM filtered),"
        " days AS (SELECT generate_series(date_trunc('day', lo), date_trunc('day', hi), interval '1 day') AS day"
        " FROM bounds WHERE lo IS NOT NULL),"
        " counts AS (SELECT date_trunc('day', ts_utc) AS day, count(*) AS rows FROM filtered GROUP BY 1)"
        " SELECT days.day::date AS date, coalesce(counts.rows, 0) AS rows,"
        " greatest(24 - coalesce(counts.rows, 0), 0) AS missing_hours"
        " FROM days LEFT JOIN counts USING (day) ORDER BY 1"
    )
    return db.query_all(sql, params)


def demand_peaks(
    ba: str | None, start: datetime | None, end: datetime | None, limit: int
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    clauses.append("demand_mwh IS NOT NULL")
    sql = (
        "SELECT ts_utc, demand_mwh FROM serving.demand_hourly"
        f"{_where(clauses)} ORDER BY demand_mwh DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def generation_summary(
    ba: str | None, start: datetime | None, end: datetime | None
) -> dict[str, Any]:
    clauses, params = _range_filters(ba, start, end)
    fuels = db.query_all(
        "SELECT fuel_type, bool_or(is_renewable) AS is_renewable,"
        " sum(generation_mwh) AS total_mwh, avg(generation_mwh) AS avg_mwh, count(*) AS rows"
        " FROM serving.generation_mix"
        f"{_where(clauses)} GROUP BY fuel_type ORDER BY total_mwh DESC NULLS LAST",
        params,
    )
    total = sum((row.get("total_mwh") or 0) for row in fuels)
    renewable = sum((row.get("total_mwh") or 0) for row in fuels if row.get("is_renewable"))
    return {
        "fuels": fuels,
        "total_mwh": total,
        "renewable_mwh": renewable,
        "renewable_share": (renewable / total) if total else None,
    }


def generation_share(
    ba: str | None, start: datetime | None, end: datetime | None, bucket: str
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    sql = (
        "SELECT date_trunc(%s, ts_utc) AS bucket,"
        " coalesce(sum(generation_mwh) FILTER (WHERE is_renewable), 0) AS renewable_mwh,"
        " coalesce(sum(generation_mwh), 0) AS total_mwh"
        " FROM serving.generation_mix"
        f"{_where(clauses)} GROUP BY 1 ORDER BY 1"
    )
    rows = db.query_all(sql, (bucket, *params))
    for row in rows:
        total = row.get("total_mwh") or 0
        row["renewable_share"] = ((row.get("renewable_mwh") or 0) / total) if total else None
    return rows


def forecast_summary(
    ba: str | None,
    start: datetime | None,
    end: datetime | None,
    model_version: str | None,
) -> list[dict[str, Any]]:
    clauses, params = _range_filters(ba, start, end)
    if model_version:
        clauses.append("model_version = %s")
        params.append(model_version)
    sql = (
        "SELECT model_version, count(*) AS n, avg(abs_error) AS mae,"
        " sqrt(avg(power(actual - predicted, 2))"
        "      FILTER (WHERE actual IS NOT NULL AND predicted IS NOT NULL)) AS rmse,"
        " avg(abs_error / nullif(abs(actual), 0)) AS mape,"
        " avg(2 * abs(predicted - actual) / nullif(abs(actual) + abs(predicted), 0)) AS smape,"
        " min(ts_utc) AS min_ts, max(ts_utc) AS max_ts"
        " FROM serving.forecast_accuracy"
        f"{_where(clauses)} GROUP BY model_version ORDER BY mae ASC NULLS LAST"
    )
    return db.query_all(sql, params)


def forecast_stream(
    ba: str | None,
    start: datetime | None,
    end: datetime | None,
    model_version: str | None,
    status: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    clauses, params = _prediction_filters(ba, status, model_version, start, end)
    sql = (
        "SELECT p.input_record_id, split_part(p.input_record_id, ':', 2) AS ba,"
        " p.event_ts, p.target_ts, p.model_version, p.input_value, p.value AS predicted,"
        " d.demand_mwh AS actual,"
        " CASE WHEN d.demand_mwh IS NOT NULL AND p.value IS NOT NULL"
        "      THEN abs(d.demand_mwh - p.value) END AS abs_error,"
        " p.status, p.predicted_at, p.latency_ms, p.error_message"
        " FROM stream.fact_prediction p"
        " LEFT JOIN serving.demand_hourly d"
        "   ON d.ba = split_part(p.input_record_id, ':', 2) AND d.ts_utc = p.target_ts"
        f"{_where(clauses)}"
        " ORDER BY p.target_ts DESC NULLS LAST, p.predicted_at DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def predictions(
    ba: str | None,
    status: str | None,
    model_version: str | None,
    start: datetime | None,
    end: datetime | None,
    limit: int,
) -> list[dict[str, Any]]:
    clauses, params = _prediction_filters(ba, status, model_version, start, end)
    sql = (
        "SELECT input_record_id, model_version, predicted_at, updated_at, event_ts, target_ts,"
        " input_value, value, status, latency_ms, error_message"
        " FROM stream.fact_prediction"
        f"{_where(clauses)} ORDER BY predicted_at DESC LIMIT %s"
    )
    return db.query_all(sql, (*params, limit))


def predictions_summary(
    ba: str | None,
    start: datetime | None,
    end: datetime | None,
    model_version: str | None,
) -> dict[str, Any]:
    clauses, params = _prediction_filters(ba, None, model_version, start, end)
    row = db.query_one(
        "SELECT count(*) AS total,"
        " count(*) FILTER (WHERE status = 'ok') AS ok,"
        " count(*) FILTER (WHERE status = 'fallback') AS fallback,"
        " count(*) FILTER (WHERE status = 'error') AS error,"
        " percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms) AS latency_p50,"
        " percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS latency_p95,"
        " max(predicted_at) AS latest"
        " FROM stream.fact_prediction"
        f"{_where(clauses)}",
        params,
    ) or {}
    statuses = db.query_all(
        "SELECT status, count(*) AS rows FROM stream.fact_prediction"
        f"{_where(clauses)} GROUP BY status ORDER BY status",
        params,
    )
    return {"counts": row, "statuses": statuses}


def data_health(ba: str | None) -> dict[str, Any]:
    latest_lineage = db.query_one(
        "SELECT id, source, target, dag_id, run_id, row_count, dq_pass, published_at"
        " FROM meta.lineage ORDER BY published_at DESC LIMIT 1"
    )
    catalog_row = db.query_one("SELECT count(*) AS rows FROM meta.catalog") or {}
    return {
        "freshness": freshness(ba),
        "tables": metadata(),
        "lineage_latest": latest_lineage,
        "catalog_rows": catalog_row.get("rows", 0),
    }
