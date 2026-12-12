"""Build analytics-ready marts from the current run's Silver stream partitions."""
import logging
from contextlib import closing
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

from utils.minio_client import LAKE_BUCKET, get_s3_client
from utils.stream_silver import FUELS

logger = logging.getLogger(__name__)
COMMON_COLUMNS = ["event_id", "event_time", "zone", "unit", "source", "stream_type"]
MARTS = {
    "demand": ("demand_observations", ["total_load_mw"]),
    "generation": (
        "generation_observations",
        ["total_generation_mw", "is_partial", "available_sources", "unavailable_sources", "calculation_method"],
    ),
    "fuel_generation": ("generation_by_fuel", ["production"]),
}


def transform_stream_to_gold(silver_result: dict) -> dict:
    day = date.fromisoformat(silver_result["date"]).isoformat()
    s3 = get_s3_client()
    results = {}
    outputs = {}
    for topic, (mart, columns) in MARTS.items():
        silver = silver_result["topics"][topic]
        results[mart] = {"rows": 0, "output": None}
        if silver["output"] is None:
            continue

        key = f"silver/stream/{topic}/{day}/data.parquet"
        if silver["output"] != f"s3://{LAKE_BUCKET}/{key}":
            raise ValueError(f"Unexpected Silver output for {topic}/{day}")
        with closing(s3.get_object(Bucket=LAKE_BUCKET, Key=key)["Body"]) as body:
            table = pq.ParquetFile(pa.BufferReader(body.read())).read(columns=COMMON_COLUMNS + columns)
        if table.num_rows != silver["rows"]:
            raise ValueError(f"Silver row count changed for {topic}/{day}")

        if topic == "fuel_generation":
            # Keep unobserved fuels as null and exclude storage and cross-border flows.
            rows = []
            for row in table.to_pylist():
                production = row.pop("production")
                rows.extend(dict(row, fuel=fuel, generation_mw=production[fuel]) for fuel in FUELS)
            schema = table.select(COMMON_COLUMNS).schema.append(pa.field("fuel", pa.string()))
            table = pa.Table.from_pylist(rows, schema=schema.append(pa.field("generation_mw", pa.float64())))

        outputs[mart] = table

    for mart, table in outputs.items():
        target = f"gold/stream/marts/{mart}/{day}/data.parquet"
        with pa.BufferOutputStream() as buffer:
            pq.write_table(table, buffer)
            payload = buffer.getvalue().to_pybytes()
        s3.put_object(Bucket=LAKE_BUCKET, Key=target, Body=payload, ContentType="application/vnd.apache.parquet")
        results[mart] = {"rows": table.num_rows, "output": f"s3://{LAKE_BUCKET}/{target}"}
        logger.info("Gold stream %s/%s: %s", mart, day, results[mart])

    return {"date": day, "marts": results}
