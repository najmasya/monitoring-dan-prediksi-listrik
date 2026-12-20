from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

def _find_env() -> None:
    try:
        from dotenv import load_dotenv

        resolved = Path(__file__).resolve()
        candidates = [Path.cwd() / ".env", *(p / ".env" for p in resolved.parents)]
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

    lake_bucket: str = os.getenv("LAKE_BUCKET", "lake")
    bronze_prefix: str = os.getenv("BRONZE_PREFIX", "bronze/electricity_maps")
    local_raw_dir: str = os.getenv("LOCAL_RAW_DIR", "data/raw")
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://127.0.0.1:9000")
    minio_access_key: str = (
        os.getenv("MINIO_APP_ACCESS_KEY")
        or os.getenv("MINIO_ACCESS_KEY")
        or os.getenv("MINIO_ROOT_USER", "pipeline")
    )
    minio_secret_key: str = (
        os.getenv("MINIO_APP_SECRET_KEY")
        or os.getenv("MINIO_SECRET_KEY")
        or os.getenv("MINIO_ROOT_PASSWORD", "change-me")
    )

    port: int = int(os.getenv("PORT", "8081"))
    job_runner_token: str = os.getenv("JOB_RUNNER_TOKEN", "change-me")

_GLOBAL_SETTINGS: Settings | None = None

def get_settings() -> Settings:
    global _GLOBAL_SETTINGS
    if _GLOBAL_SETTINGS is None:
        _GLOBAL_SETTINGS = Settings()
    return _GLOBAL_SETTINGS
