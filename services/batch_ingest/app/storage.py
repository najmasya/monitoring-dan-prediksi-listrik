from __future__ import annotations

import datetime
import hashlib
import json
import logging
from pathlib import Path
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

            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self.settings.minio_endpoint,
                aws_access_key_id=self.settings.minio_access_key,
                aws_secret_access_key=self.settings.minio_secret_key,
                region_name="us-east-1",
            )
        except Exception as e:
            logger.warning("Boto3 S3 client gagal diinisialisasi: %s", e)
            self._s3_client = None

    def _resolve_local_raw_dir(self) -> Path:
        p = Path(self.settings.local_raw_dir)
        if not p.is_absolute():
            candidates = [
                Path.cwd() / p,
                Path(__file__).resolve().parents[3] / p,
                Path(__file__).resolve().parents[2] / p,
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

        s3_success = False
        s3_key = f"{self.settings.bronze_prefix}/{dataset_name}/run={active_batch_id}"
        if self._s3_client is not None:
            import time

            max_retries = 3
            base_delay = 0.2
            for attempt in range(1, max_retries + 1):
                try:
                    self._s3_client.put_object(
                        Bucket=self.settings.lake_bucket,
                        Key=f"{s3_key}/data.json",
                        Body=data_bytes,
                        ContentType="application/json",
                    )
                    self._s3_client.put_object(
                        Bucket=self.settings.lake_bucket,
                        Key=f"{s3_key}/manifest.json",
                        Body=manifest_bytes,
                        ContentType="application/json",
                    )
                    s3_success = True
                    logger.info(
                        "Berhasil menyimpan batch '%s' ke MinIO (s3://%s/%s)",
                        active_batch_id,
                        self.settings.lake_bucket,
                        s3_key,
                    )
                    break
                except Exception as exc:
                    if attempt < max_retries:
                        delay = base_delay * (2 ** (attempt - 1))
                        logger.warning(
                            "MinIO upload attempt %d gagal (%s). Retry dalam %.2fs...",
                            attempt,
                            exc,
                            delay,
                        )
                        time.sleep(delay)
                    else:
                        logger.warning(
                            "MinIO offline / gagal diakses setelah %d percobaan (%s). Mengalihkan penyimpanan ke cache lokal.",
                            max_retries,
                            exc,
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
