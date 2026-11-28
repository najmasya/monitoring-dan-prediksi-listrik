from __future__ import annotations

import logging
import threading
import time
from typing import Any

from .config import Settings, get_settings

logger = logging.getLogger("inference_api.model")


class ChampionModel:
    """Lazy loader untuk model MLflow ``demand_forecaster@champion`` di Node C.

    Pyfunc dipakai agar aman lintas flavor (sklearn / pyfunc / dll). Jika MLflow
    belum hidup, model tetap ``None`` dan service melaporkan status ``degraded``
    sementara inference memakai strategi fallback.
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self._model: Any | None = None
        self._version: str | None = None
        self._lock = threading.Lock()
        self._last_attempt = 0.0
        self._retry_interval_seconds = 30.0

    @property
    def version(self) -> str:
        return self._version or "unloaded"

    @property
    def raw(self) -> Any | None:
        return self._model

    def is_loaded(self) -> bool:
        return self._model is not None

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
                self._model = mlflow.pyfunc.load_model(uri)
                self._version = f"{self.settings.mlflow_model_name}@{self.settings.mlflow_model_alias}"
                logger.info(
                    "Model champion dimuat dari %s (tracking=%s)",
                    uri,
                    self.settings.mlflow_tracking_uri,
                )
            except Exception as exc:  # noqa: BLE001 - MLflow bisa melempar tipe apa pun
                logger.warning("Gagal memuat model champion dari %s: %s", uri, exc)
                self._model = None

            return self._model


_GLOBAL_MODEL: ChampionModel | None = None


def get_model() -> ChampionModel:
    global _GLOBAL_MODEL
    if _GLOBAL_MODEL is None:
        _GLOBAL_MODEL = ChampionModel()
    return _GLOBAL_MODEL
