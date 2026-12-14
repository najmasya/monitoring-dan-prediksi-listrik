"""Publish a monthly hourly union of the existing weather-demand Silver partitions."""
import logging
import re
from collections import defaultdict
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

from utils.minio_client import LAKE_BUCKET, get_s3_client
from utils.weather_demand_silver import SCHEMA as INPUT_SCHEMA, ZONE, _keys, _number, _records

logger = logging.getLogger(__name__)
TARGET = f"silver/combined/weather_demand/zone={ZONE}/"
SCHEMA = pa.schema([
    *(field for field in INPUT_SCHEMA if field.name not in {"precipitation", "precipitation_coverage"}),
    ("source", pa.string()),
    ("precipitation_hourly", pa.float64()),
    ("precipitation_hourly_coverage", pa.float64()),
    ("precipitation_sample", pa.float64()),
    ("precipitation_sample_coverage", pa.float64()),
])


def combine_weather_demand_silver(month: str | None = None) -> dict:
    if month is not None:
        if not isinstance(month, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}", month):
            raise ValueError("month must be UTC YYYY-MM")
        date.fromisoformat(f"{month}-01")

    s3 = get_s3_client()
    partitions = defaultdict(list)
    for source, part, suffix in (
        ("batch", "month", r"[0-9]{4}-[0-9]{2}"),
        ("stream", "date", r"[0-9]{4}-[0-9]{2}-[0-9]{2}"),
    ):
        prefix = f"silver/{source}/weather_demand/zone={ZONE}/{part}="
        if month is not None:
            prefix += month
            suffix = "" if source == "batch" else r"-[0-9]{2}"
        for key in _keys(s3, prefix, suffix + r"/data\.parquet"):
            period = key.rsplit("/", 2)[1].split("=", 1)[1]
            partitions[period[:7]].append((source, period, key))

    outputs = []
    for period, inputs in sorted(partitions.items()):
        selected = {}
        for source, partition, key in inputs:
            seen = set()
            for row in _records(s3, key, INPUT_SCHEMA.names):
                stamp = row["datetime"]
                if (row["zone"] != ZONE or stamp is None or stamp.utcoffset() != timedelta(0)
                        or stamp.minute or stamp.second or stamp.microsecond
                        or stamp.date().isoformat()[:len(partition)] != partition):
                    raise ValueError(f"{key}: expected zone {ZONE} and an exact UTC hour within {partition}")
                if stamp in seen:
                    raise ValueError(f"{key}: duplicate Silver hour {stamp}")
                seen.add(stamp)
                load = _number(row["total_load_mw"])
                if load is not None and load < 0:
                    raise ValueError(f"{key}: negative demand at {stamp}")

                # Select a whole row: prefer non-null demand, then batch on overlaps.
                rank = (load is not None, source == "batch")
                if stamp in selected and selected[stamp][0] >= rank:
                    continue
                rain = "precipitation_hourly" if source == "batch" else "precipitation_sample"
                row[rain] = row.pop("precipitation")
                row[f"{rain}_coverage"] = row.pop("precipitation_coverage")
                row["source"] = source
                selected[stamp] = (rank, row)

        if not selected:
            continue
        rows = [selected[stamp][1] for stamp in sorted(selected)]
        key = f"{TARGET}month={period}/data.parquet"
        with pa.BufferOutputStream() as buffer:
            pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), buffer)
            payload = buffer.getvalue().to_pybytes()
        s3.put_object(Bucket=LAKE_BUCKET, Key=key, Body=payload, ContentType="application/vnd.apache.parquet")
        outputs.append({"month": period, "rows": len(rows), "output": f"s3://{LAKE_BUCKET}/{key}"})

    if not outputs:
        logger.warning("No nonempty weather-demand Silver partitions found for %s", month or "any month")
    result = {"rows": sum(item["rows"] for item in outputs), "partitions": outputs}
    logger.info("Combined Silver: %s", result)
    return result
