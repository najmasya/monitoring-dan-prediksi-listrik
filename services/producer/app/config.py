from __future__ import annotations

import os
from dataclasses import dataclass, field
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

    # Electricity Maps Configuration
    maps_api_key: str = os.getenv("ELECTRICITY_MAPS_API_KEY", "change-me")
    maps_base_url: str = os.getenv("ELECTRICITY_MAPS_BASE_URL", "https://api.electricitymaps.com/v3")
    maps_zone: str = os.getenv("ELECTRICITY_MAPS_ZONE", "ID")
    maps_replay_file: str = os.getenv("ELECTRICITY_MAPS_REPLAY_FILE", "data/sample_electricity_maps.csv")
    maps_batch_file: str = os.getenv("ELECTRICITY_MAPS_BATCH_FILE", "data/batch_raw.json")
    
    # Open Meteo Configuration
    openmeteo_latitude: float = float(os.getenv("OPENMETEO_LATITUDE", "-6.2088"))
    openmeteo_longitude: float = float(os.getenv("OPENMETEO_LONGITUDE", "106.8456"))
    openmeteo_timezone: str = os.getenv("OPENMETEO_TIMEZONE", "Asia/Jakarta")
    openmeteo_base_url: str = os.getenv("OPEN_METEO_BASE_URL", "https://api.open-meteo.com/v1")
    weather_poll_timeout: float = float(os.getenv("WEATHER_POLL_TIMEOUT", "10.0"))
    
    # Streaming Configuration
    ingestion_mode: str = field(default_factory=lambda: os.getenv("INGESTION_MODE", "hybrid").lower())
    replay_interval_seconds: float = float(os.getenv("REPLAY_INTERVAL_SECONDS", "5.0"))
    replay_start_date: str = os.getenv("REPLAY_START_DATE", "")
    weather_poll_interval: float = float(os.getenv("WEATHER_POLL_INTERVAL", "60.0"))
    
    # Multi-location Configuration
    openmeteo_multilocation_enabled: bool = os.getenv("OPEN_METEO_MULTILOCATION_ENABLED", "false").lower() == "true"
    
    # Kafka Configuration
    bootstrap_servers: str = (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BOOTSTRAP")
        or "localhost:9092"
    )
    topic_demand: str = os.getenv("KAFKA_TOPIC_DEMAND", "demand")
    topic_generation: str = os.getenv("KAFKA_TOPIC_GENERATION", "generation")
    topic_fuel_generation: str = os.getenv("KAFKA_TOPIC_FUEL_GENERATION", "fuel_generation")
    topic_weather: str = os.getenv("KAFKA_TOPIC_WEATHER", "weather")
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
