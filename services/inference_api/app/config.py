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
    port: int = int(os.getenv("PORT", "8000"))
    mlflow_tracking_uri: str = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")
    mlflow_model_name: str = os.getenv("MLFLOW_MODEL_NAME", "demand_hourly_forecaster")
    mlflow_model_alias: str = os.getenv("MLFLOW_MODEL_ALIAS", "champion_hourly_histgb")
    model_load_enabled: bool = os.getenv("MODEL_LOAD_ENABLED", "true").lower() in ("1", "true", "yes")
    model_history_hours: int = int(os.getenv("MODEL_HISTORY_HOURS", "220"))
    weather_model_enabled: bool = os.getenv("WEATHER_MODEL_ENABLED", "false").lower() in ("1", "true", "yes")

    pg_host: str = os.getenv("PG_HOST", "postgres-serving")
    pg_port: int = int(os.getenv("PG_PORT", "5432"))
    pg_db: str = os.getenv("PG_DB", "serving")
    pg_user: str = os.getenv("PG_USER", "app_writer")
    pg_password: str = os.getenv("PG_PASSWORD", "change-me")


_GLOBAL_SETTINGS: Settings | None = None


def get_settings() -> Settings:
    global _GLOBAL_SETTINGS
    if _GLOBAL_SETTINGS is None:
        _GLOBAL_SETTINGS = Settings()
    return _GLOBAL_SETTINGS
