from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _find_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    candidates = [Path.cwd() / ".env"]
    for parent in Path(__file__).resolve().parents:
        candidates.append(parent / ".env")
    for c in candidates:
        if c.exists():
            load_dotenv(c)
            break


_find_env()


@dataclass(frozen=True)
class Settings:
    port: int = int(os.getenv("PORT", "8001"))
    pg_host: str = os.getenv("PG_HOST", "postgres-serving")
    pg_port: int = int(os.getenv("PG_PORT", "5432"))
    pg_db: str = os.getenv("PG_DB", "serving")
    pg_user: str = os.getenv("PG_USER", "serving_ro")
    pg_password: str = os.getenv("PG_PASSWORD", "change-me")
    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_serving_access_key: str = os.getenv("MINIO_SERVING_ACCESS_KEY", "")
    minio_serving_secret_key: str = os.getenv("MINIO_SERVING_SECRET_KEY", "")
    lake_bucket: str = os.getenv("LAKE_BUCKET", "lake")
    demand_topic: str = os.getenv("KAFKA_TOPIC_DEMAND", "demand")


_GLOBAL_SETTINGS: Settings | None = None


def get_settings() -> Settings:
    global _GLOBAL_SETTINGS
    if _GLOBAL_SETTINGS is None:
        _GLOBAL_SETTINGS = Settings()
    return _GLOBAL_SETTINGS
