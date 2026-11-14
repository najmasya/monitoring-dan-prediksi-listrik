"""FastAPI read-only: membaca dari PostgreSQL REPLICA dengan role api_ro."""
import os

import psycopg
from fastapi import FastAPI, HTTPException, Query
from prometheus_client import make_asgi_app
from psycopg.rows import dict_row

app = FastAPI(title="DABD EIA Read-only API", version="0.1.0")
app.mount("/metrics", make_asgi_app())


def query(sql: str, params: tuple = ()):
    with psycopg.connect(os.environ["PG_API_DSN"], row_factory=dict_row) as conn:
        return conn.execute(sql, params).fetchall()


# TODO: autentikasi JWT + RBAC (Admin / Operator / Viewer) memakai JWT_SECRET

@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/ready")
def ready():
    try:
        query("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(503, f"db tidak siap: {exc}")
    return {"status": "ready"}


@app.get("/v1/demand")
def demand(respondent: str, type: str = "D", limit: int = Query(168, ge=1, le=5000)):
    return query(
        """SELECT period, respondent, type, value_mwh FROM gold.electricity_demand
           WHERE respondent = %s AND type = %s ORDER BY period DESC LIMIT %s""",
        (respondent, type, limit),
    )


@app.get("/v1/forecast")
def forecast(respondent: str):
    return query(
        "SELECT period, yhat_mwh, model_run FROM ml.forecasts WHERE respondent = %s ORDER BY period",
        (respondent,),
    )
