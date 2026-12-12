from __future__ import annotations

import datetime
import hashlib
import io
import json
import logging
from pathlib import Path
import time
from typing import Any
import uuid

from .config import Settings, get_settings

logger = logging.getLogger("raw_storage")

class RawStorageManager:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self._s3_client = None
        self._init_s3()

    def _init_s3(self) -> None:
        try:
            import boto3
            from botocore.client import Config

            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self.settings.minio_endpoint,
                aws_access_key_id=self.settings.minio_access_key,
                aws_secret_access_key=self.settings.minio_secret_key,
                config=Config(
                    signature_version="s3v4",
                    connect_timeout=3,
                    read_timeout=15,
                    retries={"max_attempts": 1},
                ),
                region_name="us-east-1",
            )
        except Exception as e:
            logger.warning("Boto3 S3 client gagal diinisialisasi: %s", e)
            self._s3_client = None

    def _upload_objects_with_retry(
        self,
        objects: list[tuple[str, bytes, str]],
        label: str,
        max_retries: int = 3,
        base_delay: float = 0.2,
    ) -> bool:
        """Upload one or more objects to MinIO S3 with exponential backoff retries."""
        if self._s3_client is None:
            return False

        for attempt in range(1, max_retries + 1):
            try:
                for key, body, content_type in objects:
                    self._s3_client.put_object(
                        Bucket=self.settings.lake_bucket,
                        Key=key,
                        Body=body,
                        ContentType=content_type,
                    )
                return True
            except Exception as exc:
                if attempt < max_retries:
                    delay = base_delay * (2 ** (attempt - 1))
                    logger.warning(
                        "MinIO upload '%s' attempt %d gagal (%s). Retry dalam %.2fs...",
                        label,
                        attempt,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
                else:
                    logger.warning(
                        "MinIO offline / gagal diakses untuk '%s' setelah %d percobaan (%s). Mengalihkan penyimpanan ke cache lokal.",
                        label,
                        max_retries,
                        exc,
                    )
        return False

    def _resolve_local_raw_dir(self) -> Path:
        p = Path(self.settings.local_raw_dir)
        if not p.is_absolute():
            resolved = Path(__file__).resolve()
            candidates = [
                Path.cwd() / p,
                *(parent / p for parent in resolved.parents),
                Path("/srv") / p,
            ]
            for c in candidates:
                if c.parent.exists():
                    p = c
                    break
        p.mkdir(parents=True, exist_ok=True)
        return p

    def save_batch(
        self,
        records: Any,
        dataset_name: str = "electricity_maps",
        batch_id: str | None = None,
        source: str = "electricity_maps",
        explicit_row_count: int | None = None,
        explicit_ingest_time: str | None = None,
    ) -> dict[str, Any]:

        active_batch_id = batch_id or str(uuid.uuid4())
        ingest_time = explicit_ingest_time or datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

        data_json_str = json.dumps(records, indent=2, ensure_ascii=False)
        data_bytes = data_json_str.encode("utf-8")
        row_count = explicit_row_count if explicit_row_count is not None else (len(records) if isinstance(records, list) else 1)
        checksum_sha256 = hashlib.sha256(data_bytes).hexdigest()

        manifest = {
            "batch_id": active_batch_id,
            "source": source,
            "dataset": dataset_name,
            "ingest_time": ingest_time,
            "row_count": row_count,
            "checksum_sha256": checksum_sha256,
        }
        manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")

        s3_key = f"{self.settings.bronze_prefix}/{dataset_name}/run={active_batch_id}"
        s3_success = self._upload_objects_with_retry(
            objects=[
                (f"{s3_key}/data.json", data_bytes, "application/json"),
                (f"{s3_key}/manifest.json", manifest_bytes, "application/json"),
            ],
            label=active_batch_id,
        )
        if s3_success:
            logger.info(
                "Berhasil menyimpan batch '%s' ke MinIO (s3://%s/%s)",
                active_batch_id,
                self.settings.lake_bucket,
                s3_key,
            )

        local_base = self._resolve_local_raw_dir() / dataset_name / f"run={active_batch_id}"
        local_base.mkdir(parents=True, exist_ok=True)
        (local_base / "data.json").write_bytes(data_bytes)
        (local_base / "manifest.json").write_bytes(manifest_bytes)

        return {
            "batch_id": active_batch_id,
            "source": source,
            "ingest_time": ingest_time,
            "row_count": row_count,
            "checksum_sha256": checksum_sha256,
            "saved_to_minio": s3_success,
            "minio_path": f"s3://{self.settings.lake_bucket}/{s3_key}" if s3_success else None,
            "local_path": str(local_base),
            "status": "stored_minio_and_local" if s3_success else "stored_local_fallback",
        }

    def save_bronze_parquet(
        self,
        rows: list[dict[str, Any]],
        batch_id: str,
        source: str = "electricity_maps",
        explicit_ingest_time: str | None = None,
    ) -> dict[str, Any]:
        """Serialize flattened Bronze rows to Parquet (Node B silver.py compatible) and store to MinIO + local."""
        ingest_time = explicit_ingest_time or datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
        if not rows:
            return {
                "batch_id": batch_id,
                "source": source,
                "ingest_time": ingest_time,
                "row_count": 0,
                "checksum_sha256": None,
                "saved_to_minio": False,
                "minio_path": None,
                "local_path": None,
                "status": "skipped_empty",
            }

        import pandas as pd

        df = pd.DataFrame(rows)
        for col in ("datetime", "zone"):
            if col in df.columns:
                df[col] = df[col].astype("string")
        for col in df.columns:
            if col not in ("datetime", "zone"):
                df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

        buf = io.BytesIO()
        df.to_parquet(buf, index=False, engine="pyarrow")
        parquet_bytes = buf.getvalue()
        checksum_sha256 = hashlib.sha256(parquet_bytes).hexdigest()

        manifest = {
            "batch_id": batch_id,
            "source": source,
            "dataset": "bronze_parquet",
            "ingest_time": ingest_time,
            "row_count": len(df),
            "checksum_sha256": checksum_sha256,
            "columns": list(df.columns),
        }
        manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")

        s3_key = f"{self.settings.bronze_prefix}/batch_parquet/run={batch_id}"
        s3_success = self._upload_objects_with_retry(
            objects=[
                (f"{s3_key}/data.parquet", parquet_bytes, "application/octet-stream"),
                (f"{s3_key}/manifest.json", manifest_bytes, "application/json"),
            ],
            label=f"{batch_id}_parquet",
        )
        if s3_success:
            logger.info(
                "Berhasil menyimpan Bronze Parquet '%s' (%d baris) ke MinIO (s3://%s/%s/data.parquet)",
                batch_id,
                len(df),
                self.settings.lake_bucket,
                s3_key,
            )

        local_base = self._resolve_local_raw_dir() / "batch_parquet" / f"run={batch_id}"
        local_base.mkdir(parents=True, exist_ok=True)
        (local_base / "data.parquet").write_bytes(parquet_bytes)
        (local_base / "manifest.json").write_bytes(manifest_bytes)

        return {
            "batch_id": batch_id,
            "source": source,
            "ingest_time": ingest_time,
            "row_count": len(df),
            "checksum_sha256": checksum_sha256,
            "saved_to_minio": s3_success,
            "minio_path": f"s3://{self.settings.lake_bucket}/{s3_key}/data.parquet" if s3_success else None,
            "local_path": str(local_base / "data.parquet"),
            "status": "stored_minio_and_local" if s3_success else "stored_local_fallback",
        }
