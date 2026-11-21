"""MinIO / S3 client and DuckDB S3 connection helpers."""
import os
import boto3
from botocore.client import Config
import duckdb

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "pipeline")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "change-me-min-8-chars")
LAKE_BUCKET = os.getenv("LAKE_BUCKET", "lake")
DQ_BUCKET = os.getenv("DQ_BUCKET", "dq-reports")
QUARANTINE_BUCKET = os.getenv("QUARANTINE_BUCKET", "quarantine")


def get_s3_client():
    """Returns a configured boto3 S3 client pointing to MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def configure_duckdb_s3(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    """Configures DuckDB with httpfs extension to query MinIO S3 directly."""
    con.execute("INSTALL httpfs; LOAD httpfs;")
    
    endpoint = MINIO_ENDPOINT
    use_ssl = False
    if endpoint.startswith("http://"):
        endpoint = endpoint[len("http://"):]
        use_ssl = False
    elif endpoint.startswith("https://"):
        endpoint = endpoint[len("https://"):]
        use_ssl = True

    con.execute(f"SET s3_endpoint='{endpoint}';")
    con.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}';")
    con.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}';")
    con.execute(f"SET s3_use_ssl={'true' if use_ssl else 'false'};")
    con.execute("SET s3_url_style='path';")
    return con


def get_duckdb_con() -> duckdb.DuckDBPyConnection:
    """Creates a memory-based DuckDB connection configured for MinIO."""
    con = duckdb.connect(database=":memory:")
    return configure_duckdb_s3(con)
