from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from .config import Settings, get_settings

logger = logging.getLogger("consumer_storage")

class StreamStorageManager:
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
            logger.debug("Boto3 client tidak aktif (mode local raw storage): %s", e)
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
        return p

    def save_stream_event(self, topic: str, event: dict[str, Any]) -> dict[str, Any]:

        event_time_str = event.get("event_time", "")

        date_folder = event_time_str[:10] if len(event_time_str) >= 10 else "unknown_date"
        event_id = event.get("event_id", "event")
        safe_event_id = event_id.replace(":", "_")

        stored_event = event
        storage_topic = topic
        weather_city = None
        if topic == self.settings.topic_weather:
            data = event.get("data", {})
            weather_city = data.get("city") if isinstance(data, dict) else None
            if weather_city:
                stored_event = data
                storage_topic = f"weather/city={weather_city}"

        raw_bytes = json.dumps(stored_event, ensure_ascii=False, indent=2).encode("utf-8")

        base_dir = self._resolve_local_raw_dir()
        stream_dir = base_dir / "stream" / storage_topic / date_folder
        stream_dir.mkdir(parents=True, exist_ok=True)

        local_file = stream_dir / f"{safe_event_id}.json"
        local_file.write_bytes(raw_bytes)

        jsonl_file = stream_dir / f"{topic}_{date_folder}.jsonl"
        compact_line = json.dumps(stored_event, ensure_ascii=False) + "\n"
        with open(jsonl_file, "a", encoding="utf-8") as f:
            f.write(compact_line)

        s3_saved = False
        s3_key = None

        if self._s3_client is not None:
            if weather_city:
                prefix = f"bronze/stream/weather/city={weather_city}/date={date_folder}"
            elif self.settings.bronze_stream_prefix:
                prefix = f"{self.settings.bronze_stream_prefix.rstrip('/')}/{topic}/date={date_folder}"
            else:
                prefix = f"{self.settings.bronze_prefix}/stream/{topic}/{date_folder}"
            s3_key = f"{prefix}/{safe_event_id}.json"
            try:
                self._s3_client.put_object(
                    Bucket=self.settings.lake_bucket,
                    Key=s3_key,
                    Body=raw_bytes,
                    ContentType="application/json",
                )
                s3_saved = True
            except Exception as e:
                logger.warning("Gagal menulis stream event ke MinIO S3 (%s): %s", s3_key, e)

        return {
            "local_path": str(local_file),
            "jsonl_path": str(jsonl_file),
            "s3_saved": s3_saved,
            "s3_key": s3_key,
        }
