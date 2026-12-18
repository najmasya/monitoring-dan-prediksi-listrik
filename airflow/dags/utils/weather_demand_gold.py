"""Create a retrospective hourly research dataset, not a live feature feed."""
import io
import re
from contextlib import closing
from datetime import datetime, timedelta, timezone
from statistics import mean
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from utils.minio_client import LAKE_BUCKET, get_s3_client
from utils.weather_demand_silver import SCHEMA as SILVER_SCHEMA

SOURCE = "silver/batch/weather_demand/zone=ID/"
TARGET = "gold/batch/features/weather_demand_hourly/zone=ID/"
HEAT_THRESHOLD_C = 26.0
WIB = ZoneInfo("Asia/Jakarta")
LAGS = (1, 24, 168)
SCHEMA = pa.schema([
    *SILVER_SCHEMA,
    ("date_wib", pa.date32()),
    ("hour_wib", pa.int8()),
    ("day_of_week_wib", pa.int8()),
    ("month_wib", pa.int8()),
    ("is_weekend", pa.bool_()),
    ("is_national_holiday", pa.bool_()),
    ("heat_above_26c", pa.float64()),
    *((f"lag_{lag}h", pa.float64()) for lag in LAGS),
    ("rolling_mean_24h", pa.float64()),
], metadata={b"feature_use": b"retrospective_analysis", b"weather_alignment": b"same_utc_hour"})


def build_features(rows, start, end, holidays):
    by_time = {}
    for row in rows:
        stamp = row["datetime"]
        if (stamp is None or stamp.tzinfo is None or stamp.utcoffset() != timedelta(0)
                or stamp.minute or stamp.second or stamp.microsecond or row["zone"] != "ID"):
            raise ValueError("Expected zone ID and exact UTC hour in Silver")
        if stamp in by_time:
            raise ValueError(f"Duplicate Silver hour: {stamp}")
        by_time[stamp] = row

    def load_before(stamp, hours):
        return by_time.get(stamp - timedelta(hours=hours), {}).get("total_load_mw")

    features = []
    for stamp in sorted(by_time):
        if not start <= stamp < end:
            continue
        row = by_time[stamp]
        local = stamp.astimezone(WIB)
        prior_day = [load_before(stamp, offset) for offset in range(1, 25)]
        temperature = row["temperature_2m"]
        features.append({
            **row,
            "date_wib": local.date(),
            "hour_wib": local.hour,
            "day_of_week_wib": local.weekday(),
            "month_wib": local.month,
            "is_weekend": local.weekday() >= 5,
            "is_national_holiday": local.date() in holidays,
            "heat_above_26c": None if temperature is None else max(temperature - HEAT_THRESHOLD_C, 0.0),
            **{f"lag_{lag}h": load_before(stamp, lag) for lag in LAGS},
            "rolling_mean_24h": None if None in prior_day else mean(prior_day),
        })
    return pa.Table.from_pylist(features, schema=SCHEMA)


def transform_weather_demand_to_gold(month=None):
    """Refresh one UTC month or all available batch Silver months."""
    from holidays import country_holidays

    if month is not None and (not isinstance(month, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}", month)):
        raise ValueError("month must be UTC YYYY-MM")
    if month is not None:
        datetime.strptime(month, "%Y-%m")
    s3 = get_s3_client()
    available = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LAKE_BUCKET, Prefix=SOURCE):
        for item in page.get("Contents", []):
            key = item["Key"]
            match = re.fullmatch(r"month=([0-9]{4}-[0-9]{2})/data\.parquet", key[len(SOURCE):])
            if match:
                available[match[1]] = key
    if not available or (month is not None and month not in available):
        raise ValueError(f"No batch weather-demand Silver partition found for {month or 'any month'}")

    calendar = country_holidays("ID", observed=False, categories="public")

    def read_month(period):
        with closing(s3.get_object(Bucket=LAKE_BUCKET, Key=available[period])["Body"]) as body:
            rows = pq.ParquetFile(io.BytesIO(body.read())).read(columns=SILVER_SCHEMA.names).to_pylist()
        if not rows or any(row["datetime"] is None or row["datetime"].strftime("%Y-%m") != period for row in rows):
            raise ValueError(f"Empty or misplaced Silver data in {period}")
        return rows

    total = 0
    months = [month] if month else sorted(available)
    for period in months:
        start = datetime.strptime(period, "%Y-%m").replace(tzinfo=timezone.utc)
        end = (start + timedelta(days=32)).replace(day=1)
        lookback = start - timedelta(hours=max(LAGS))
        previous = lookback.strftime("%Y-%m")
        rows = read_month(period)
        if previous in available:
            rows += [row for row in read_month(previous) if row["datetime"] >= lookback]
        table = build_features(rows, start, end, calendar)
        key = f"{TARGET}month={period}/data.parquet"
        with pa.BufferOutputStream() as buffer:
            pq.write_table(table, buffer)
            payload = buffer.getvalue().to_pybytes()
        s3.put_object(Bucket=LAKE_BUCKET, Key=key, Body=payload, ContentType="application/vnd.apache.parquet")
        total += table.num_rows
    return {"months": len(months), "rows": total, "prefix": f"s3://{LAKE_BUCKET}/{TARGET}"}
