"""Batch: EIA API v2 -> Bronze (JSON) -> Silver (Parquet) -> Gold (Parquet) -> PostgreSQL."""
import io
import json
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests
from prefect import flow, get_run_logger, task

from dabd_common.db import get_connection
from dabd_common.s3 import get_s3

EIA_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"
PAGE_SIZE = 5000
BRONZE = os.getenv("BUCKET_BRONZE", "bronze")
SILVER = os.getenv("BUCKET_SILVER", "silver")
GOLD = os.getenv("BUCKET_GOLD", "gold")


@task(retries=3, retry_delay_seconds=30)
def extract_bronze(start: str, end: str) -> str:
    log, s3 = get_run_logger(), get_s3()
    prefix = f"eia/region-data/run={datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
    offset = part = 0
    while True:
        params = {
            "api_key": os.environ["EIA_API_KEY"], "frequency": "hourly", "data[0]": "value",
            "start": start, "end": end, "sort[0][column]": "period", "sort[0][direction]": "asc",
            "offset": offset, "length": PAGE_SIZE,
        }
        resp = requests.get(EIA_URL, params=params, timeout=60)
        resp.raise_for_status()
        rows = resp.json()["response"]["data"]
        if not rows:
            break
        s3.put_object(Bucket=BRONZE, Key=f"{prefix}/part-{part:05d}.json", Body=json.dumps(rows).encode())
        part += 1
        offset += PAGE_SIZE
        if len(rows) < PAGE_SIZE:
            break
    log.info("bronze selesai: %s (%d part)", prefix, part)
    return prefix


def _read_bronze(prefix: str) -> pd.DataFrame:
    s3, frames = get_s3(), []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BRONZE, Prefix=prefix):
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket=BRONZE, Key=obj["Key"])["Body"].read()
            frames.append(pd.DataFrame(json.loads(body)))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _put_parquet(df: pd.DataFrame, bucket: str, key: str) -> None:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    get_s3().put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


@task
def transform_silver(prefix: str) -> str:
    df = _read_bronze(prefix)
    if df.empty:
        return ""
    df = df.rename(columns={"respondent-name": "respondent_name", "type-name": "type_name", "value-units": "value_units"})
    df["period"] = pd.to_datetime(df["period"], format="%Y-%m-%dT%H", utc=True)
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["period", "respondent", "type", "value"])
    df = df.drop_duplicates(subset=["period", "respondent", "type"])
    key = f"{prefix}/data.parquet"
    _put_parquet(df, SILVER, key)
    return key


@task
def build_gold(silver_key: str) -> str:
    raw = get_s3().get_object(Bucket=SILVER, Key=silver_key)["Body"].read()
    df = pd.read_parquet(io.BytesIO(raw))
    # TODO: tambah agregasi/fitur sesuai kebutuhan (harian, per wilayah, dsb.)
    gold = df[["period", "respondent", "respondent_name", "type", "value"]].rename(columns={"value": "value_mwh"})
    key = silver_key
    _put_parquet(gold, GOLD, key)
    return key


@task
def load_postgres(gold_key: str) -> int:
    raw = get_s3().get_object(Bucket=GOLD, Key=gold_key)["Body"].read()
    df = pd.read_parquet(io.BytesIO(raw))
    with get_connection("primary") as conn, conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE _stg (LIKE gold.electricity_demand INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy("COPY _stg (period, respondent, respondent_name, type, value_mwh) FROM STDIN") as cp:
            for row in df.itertuples(index=False, name=None):
                cp.write_row(row)
        cur.execute(
            """INSERT INTO gold.electricity_demand (period, respondent, respondent_name, type, value_mwh)
               SELECT period, respondent, respondent_name, type, value_mwh FROM _stg
               ON CONFLICT (period, respondent, type)
               DO UPDATE SET value_mwh = EXCLUDED.value_mwh, ingested_at = now()"""
        )
    return len(df)


@flow(name="eia-batch")
def eia_batch_flow(lookback_days: int = 7):
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=lookback_days)
    fmt = "%Y-%m-%dT%H"
    prefix = extract_bronze(start.strftime(fmt), end.strftime(fmt))
    silver_key = transform_silver(prefix)
    if silver_key:
        load_postgres(build_gold(silver_key))
