from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

def _find_env() -> None:
    try:
        from dotenv import load_dotenv

        candidates = [
            Path.cwd() / ".env",
            Path(__file__).resolve().parents[2] / ".env",
            Path(__file__).resolve().parents[3] / ".env",
        ]
        for c in candidates:
            if c.exists():
                load_dotenv(c)
                break
    except ImportError:
        pass

_find_env()

@dataclass(frozen=True)
class Settings:

    maps_api_key: str = os.getenv("ELECTRICITY_MAPS_API_KEY", "change-me")
    maps_base_url: str = os.getenv("ELECTRICITY_MAPS_BASE_URL", "https://api.electricitymaps.com/v3")
    maps_zone: str = os.getenv("ELECTRICITY_MAPS_ZONE", "ID")
    maps_replay_file: str = os.getenv("ELECTRICITY_MAPS_REPLAY_FILE", "data/sample_electricity_maps.csv")
    maps_batch_file: str = os.getenv("ELECTRICITY_MAPS_BATCH_FILE", "data/batch_raw.json")
    ingestion_mode: str = os.getenv("INGESTION_MODE", "replay").lower()
    replay_interval_seconds: float = float(os.getenv("REPLAY_INTERVAL_SECONDS", "2.0"))

    bootstrap_servers: str = (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BOOTSTRAP")
        or "localhost:9092"
    )
    topic_demand: str = os.getenv("KAFKA_TOPIC_DEMAND", "demand")
    topic_generation: str = os.getenv("KAFKA_TOPIC_GENERATION", "generation")
    topic_fuel_generation: str = os.getenv("KAFKA_TOPIC_FUEL_GENERATION", "fuel_generation")
    topic_dlq: str = os.getenv("KAFKA_TOPIC_DLQ", "dlq")
    consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "grid-consumer")
    allowed_lateness_minutes: int = int(os.getenv("ALLOWED_LATENESS_MINUTES", "180"))

    lake_bucket: str = os.getenv("LAKE_BUCKET", "lake")
    bronze_prefix: str = os.getenv("BRONZE_PREFIX", "bronze/electricity_maps")
    local_raw_dir: str = os.getenv("LOCAL_RAW_DIR", "data/raw")
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000")
    minio_access_key: str = os.getenv("MINIO_APP_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER", "pipeline")
    minio_secret_key: str = os.getenv("MINIO_APP_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD", "change-me")

    inference_url: str = os.getenv("INFERENCE_URL", "http://127.0.0.1:8000")
    job_runner_token: str = os.getenv("JOB_RUNNER_TOKEN", "change-me")

_GLOBAL_SETTINGS: Settings | None = None

def get_settings() -> Settings:
    global _GLOBAL_SETTINGS
    if _GLOBAL_SETTINGS is None:
        _GLOBAL_SETTINGS = Settings()
    return _GLOBAL_SETTINGS
