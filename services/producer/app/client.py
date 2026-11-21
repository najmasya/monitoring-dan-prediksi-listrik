from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Any, Generator, Iterator

import requests
from .config import Settings, get_settings

logger = logging.getLogger("electricity_maps_client")

class ElectricityMapsClient:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.session = requests.Session()
        if self.settings.maps_api_key and self.settings.maps_api_key != "change-me":
            self.session.headers.update({"auth-token": self.settings.maps_api_key})

    def _resolve_replay_file(self) -> Path:
        target = self.settings.maps_replay_file
        candidates = [
            Path(target),
            Path.cwd() / target,
            Path(__file__).resolve().parents[3] / target,
            Path(__file__).resolve().parents[2] / target,
            Path("/srv") / target,
        ]
        for c in candidates:
            if c.exists() and c.is_file():
                return c
        raise FileNotFoundError(
            f"File replay '{target}' tidak ditemukan. Lokasi diperiksa: {[str(c) for c in candidates]}"
        )

    def _resolve_batch_file(self) -> Path:
        target = self.settings.maps_batch_file
        candidates = [
            Path(target),
            Path.cwd() / target,
            Path(__file__).resolve().parents[3] / target,
            Path(__file__).resolve().parents[2] / target,
            Path("/srv") / target,
        ]
        for c in candidates:
            if c.exists() and c.is_file():
                return c
        raise FileNotFoundError(
            f"File batch '{target}' tidak ditemukan. Lokasi diperiksa: {[str(c) for c in candidates]}"
        )

    def load_historical_batch_raw(self) -> dict[str, Any]:

        import json
        file_path = self._resolve_batch_file()
        with open(file_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def fetch_replay_records(self) -> list[dict[str, Any]]:

        file_path = self._resolve_replay_file()
        records: list[dict[str, Any]] = []
        with open(file_path, "r", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            for row in reader:
                records.append(dict(row))
        return records

    def stream_replay_records(self) -> Iterator[dict[str, Any]]:

        file_path = self._resolve_replay_file()
        with open(file_path, "r", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            for row in reader:
                yield dict(row)

    def fetch_live_breakdown(self, zone: str | None = None) -> dict[str, Any]:

        target_zone = zone or self.settings.maps_zone
        url = f"{self.settings.maps_base_url.rstrip('/')}/power-breakdown/latest"
        params = {"zone": target_zone}
        resp = self.session.get(url, params=params, timeout=10)
        resp.raise_for_status()
        return resp.json()

    def get_records(self) -> list[dict[str, Any]]:

        if self.settings.ingestion_mode == "live":
            try:
                live_data = self.fetch_live_breakdown()
                return [live_data]
            except Exception as exc:
                logger.warning(
                    "Gagal menghubungi Electricity Maps Live API (%s). Melakukan fallback ke data replay.",
                    exc,
                )
                return self.fetch_replay_records()
        return self.fetch_replay_records()

    def ping(self) -> dict[str, Any]:

        if self.settings.ingestion_mode == "live" and self.settings.maps_api_key != "change-me":
            try:
                resp = self.session.get(
                    f"{self.settings.maps_base_url.rstrip('/')}/zones",
                    timeout=10,
                )
                return {"mode": "live", "status": "ok" if resp.ok else "degraded"}
            except Exception as e:
                return {"mode": "live", "status": "unreachable", "error": str(e)}

        try:
            fp = self._resolve_replay_file()
            return {"mode": "replay", "status": "ok", "file": str(fp), "exists": True}
        except Exception as e:
            return {"mode": "replay", "status": "missing_file", "error": str(e)}
