"""Bronze layer utilities: verify and locate raw landed data in MinIO."""
import logging
import os
from utils.minio_client import get_s3_client, LAKE_BUCKET

logger = logging.getLogger(__name__)


def list_bronze_files(prefix: str | None = None) -> list[str]:
    """List electricity inputs for the legacy batch medallion DAG."""
    if prefix is None:
        prefix = os.getenv("BRONZE_BATCH_READER_PREFIX", "bronze/").rstrip("/") + "/"
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=LAKE_BUCKET, Prefix=prefix)
    
    files = []
    for page in pages:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith("/"):
                files.append(f"s3://{LAKE_BUCKET}/{key}")
    logger.info("Found %d bronze files under prefix %s", len(files), prefix)
    return files


def check_bronze_landing(min_files: int = 1) -> dict:
    """Verifies that at least min_files exist in bronze/."""
    files = list_bronze_files()
    if len(files) < min_files:
        err = (
            f"Belum ada data mentah di s3://{LAKE_BUCKET}/bronze/! "
            f"Ditemukan 0 file. Jalankan batch ingest atau stream producer terlebih dahulu."
        )
        logger.error(err)
        raise ValueError(err)
    return {"status": "ready", "file_count": len(files), "files": files}

