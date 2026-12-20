from __future__ import annotations

import ast
import json
import logging
import threading
import time
from dataclasses import replace
from functools import lru_cache
from typing import Any

from .config import Settings, get_settings

logger = logging.getLogger("inference_api.model")

DEFAULT_FEATURES = [
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "month",
    "lag_1h",
    "lag_2h",
    "rolling_mean_24h",
    "rolling_std_24h",
    "lag_24h",
    "lag_168h",
]


def _parse_feature_list(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    if not isinstance(raw, str) or not raw.strip():
        return list(DEFAULT_FEATURES)
    text = raw.strip()
    for loader in (json.loads, ast.literal_eval):
        try:
            value = loader(text)
            if isinstance(value, list):
                return [str(item) for item in value]
        except (ValueError, SyntaxError):
            continue
    cleaned = text.strip("[]").replace("'", "").replace('"', "")
    features = [item.strip() for item in cleaned.split(",") if item.strip()]
    return features or list(DEFAULT_FEATURES)


class ChampionModel:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self._model: Any | None = None
        self._version: str | None = None
        self._version_number: str | None = None
        self._run_id: str | None = None
        self._features: list[str] = list(DEFAULT_FEATURES)
        self._target_mode: str = "level"
        self._lock = threading.Lock()
        self._last_attempt = 0.0
        self._retry_interval_seconds = 30.0

    @property
    def version(self) -> str:
        return self._version or "unloaded"

    @property
    def version_number(self) -> str | None:
        return self._version_number

    @property
    def run_id(self) -> str | None:
        return self._run_id

    @property
    def features(self) -> list[str]:
        return list(self._features)

    @property
    def target_mode(self) -> str:
        return self._target_mode

    @property
    def raw(self) -> Any | None:
        return self._model

    def is_loaded(self) -> bool:
        return self._model is not None

    def _load_metadata(self) -> None:
        import mlflow
        from mlflow.tracking import MlflowClient

        client = MlflowClient(tracking_uri=self.settings.mlflow_tracking_uri)
        model_version = client.get_model_version_by_alias(
            self.settings.mlflow_model_name,
            self.settings.mlflow_model_alias,
        )
        self._version_number = str(model_version.version)
        self._run_id = model_version.run_id
        run = client.get_run(model_version.run_id)
        params = run.data.params
        tags = run.data.tags
        self._target_mode = (params.get("target_mode") or tags.get("target_mode") or "level").lower()
        feature_raw = tags.get("feature_list") or params.get("feature_list")
        self._features = _parse_feature_list(feature_raw)
        logger.info(
            "Metadata model: version=%s run=%s target_mode=%s features=%s",
            self._version_number,
            self._run_id,
            self._target_mode,
            self._features,
        )

    def load(self, force: bool = False) -> Any | None:
        if not self.settings.model_load_enabled:
            return None

        with self._lock:
            if self._model is not None and not force:
                return self._model

            now = time.time()
            if not force and (now - self._last_attempt) < self._retry_interval_seconds:
                return self._model
            self._last_attempt = now

            uri = (
                f"models:/{self.settings.mlflow_model_name}"
                f"@{self.settings.mlflow_model_alias}"
            )
            try:
                import mlflow

                mlflow.set_tracking_uri(self.settings.mlflow_tracking_uri)
                try:
                    self._load_metadata()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Gagal membaca metadata model %s: %s", uri, exc)
                self._model = mlflow.pyfunc.load_model(uri)
                self._version = f"{self.settings.mlflow_model_name}@{self.settings.mlflow_model_alias}"
                logger.info(
                    "Model champion dimuat dari %s (tracking=%s)",
                    uri,
                    self.settings.mlflow_tracking_uri,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("Gagal memuat model champion dari %s: %s", uri, exc)
                self._model = None

            return self._model


_GLOBAL_MODEL: ChampionModel | None = None


def get_model() -> ChampionModel:
    global _GLOBAL_MODEL
    if _GLOBAL_MODEL is None:
        _GLOBAL_MODEL = ChampionModel()
    return _GLOBAL_MODEL


@lru_cache(maxsize=1)
def get_weather_model() -> ChampionModel | None:
    settings = get_settings()
    if not settings.weather_model_enabled:
        return None
    return ChampionModel(replace(settings, mlflow_model_name="demand_hourly_weather_forecaster",
                                 mlflow_model_alias="champion_weather"))
