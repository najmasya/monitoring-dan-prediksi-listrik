from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from .model import ChampionModel, get_model

logger = logging.getLogger("inference_api.predictor")

NAIVE_VERSION = "naive-persistence"


def _build_features(payload: dict[str, Any]) -> dict[str, Any]:
    """Bangun fitur minimal dari payload consumer.

    Payload dari Node A hanya berisi ``event_id, datetime, total_load_mw, zone``.
    Fitur lag/bauran pembangkit belum tersedia di payload sehingga strategi
    prediksi untuk sementara memakai nilai ``total_load_mw`` terakhir (naive
    persistence). Fungsi ini sengaja dipisah agar mudah diganti nanti.
    """
    raw_dt = payload.get("datetime")
    hour: int | None = None
    day_of_week: int | None = None
    if isinstance(raw_dt, str):
        try:
            parsed = datetime.fromisoformat(raw_dt.replace("Z", "+00:00"))
            hour = parsed.hour
            day_of_week = parsed.weekday()
        except ValueError:
            pass

    return {
        "datetime": raw_dt,
        "hour": hour,
        "day_of_week": day_of_week,
        "total_load_mw": payload.get("total_load_mw"),
        "zone": payload.get("zone"),
    }


def predict(
    payload: dict[str, Any], model: ChampionModel | None = None
) -> tuple[float | None, str, str]:
    """Kembalikan ``(value, status, model_version)``.

    status: ``ok`` bila prediksi dari model champion, ``fallback`` bila memakai
    naive persistence. Fungsi ini belum memakai fitur lengkap; strategi final
    menunggu kontrak dengan Node C.
    """
    model = model or get_model()
    naive_value = payload.get("total_load_mw")

    loaded = model.raw if model.is_loaded() else model.load()
    if loaded is not None:
        try:
            import pandas as pd

            frame = pd.DataFrame([_build_features(payload)])
            result = loaded.predict(frame)
            value = float(result[0])
            return value, "ok", model.version
        except Exception as exc:  # noqa: BLE001
            logger.warning("Prediksi model gagal, fallback ke naive persistence: %s", exc)

    return naive_value, "fallback", NAIVE_VERSION
