import io

import boto3
import pandas as pd

from . import config

_client = None


def get_client():
    global _client
    if _client is None:
        _client = boto3.client(
            "s3",
            endpoint_url=config.MINIO_ENDPOINT,
            aws_access_key_id=config.MINIO_ACCESS_KEY,
            aws_secret_access_key=config.MINIO_SECRET_KEY,
        )
    return _client


def read_parquet(key):
    response = get_client().get_object(Bucket=config.LAKE_BUCKET, Key=key)
    return pd.read_parquet(io.BytesIO(response["Body"].read()))


def object_version(key):
    head = get_client().head_object(Bucket=config.LAKE_BUCKET, Key=key)
    return str(head.get("ETag", "")).strip('"')


def write_parquet(frame, key):
    buffer = io.BytesIO()
    frame.to_parquet(buffer, index=False)
    get_client().put_object(Bucket=config.LAKE_BUCKET, Key=key, Body=buffer.getvalue())
