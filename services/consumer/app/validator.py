from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import jsonschema

def _find_schemas_dir() -> Path:
    candidates = [
        Path.cwd() / "schemas",
        *(root / "schemas" for root in Path(__file__).resolve().parents[2:4]),
        Path("/srv/schemas"),
        Path("/app/schemas"),
    ]
    for c in candidates:
        if c.exists() and (c / "envelope.json").exists():
            return c
    raise FileNotFoundError(
        f"Direktori schemas tidak ditemukan. Lokasi yang diperiksa: {[str(c) for c in candidates]}"
    )

class SchemaValidator:
    def __init__(self, schemas_dir: Path | str | None = None) -> None:
        if schemas_dir is None:
            self.schemas_dir = _find_schemas_dir()
        else:
            self.schemas_dir = Path(schemas_dir)

        self._validators: dict[str, jsonschema.Draft7Validator] = {}
        self._load_schemas()

    def _load_schemas(self) -> None:
        schema_names = ["envelope", "demand", "generation", "fuel_generation", "weather", "dlq"]
        for name in schema_names:
            file_path = self.schemas_dir / f"{name}.json"
            if not file_path.exists():
                raise FileNotFoundError(f"File schema '{file_path}' tidak ditemukan.")
            with open(file_path, "r", encoding="utf-8") as f:
                schema_json = json.load(f)
            self._validators[name] = jsonschema.Draft7Validator(schema_json)

    def validate_envelope(self, event: dict[str, Any]) -> tuple[bool, str | None]:
        validator = self._validators["envelope"]
        errors = list(validator.iter_errors(event))
        if errors:
            msg = "; ".join(f"{e.path}: {e.message}" for e in errors)
            return False, f"Envelope validation error: {msg}"
        return True, None

    def validate_payload(self, topic: str, data: dict[str, Any]) -> tuple[bool, str | None]:
        if topic not in self._validators:
            return False, f"Tidak ada schema untuk topic '{topic}'"
        validator = self._validators[topic]
        errors = list(validator.iter_errors(data))
        if errors:
            msg = "; ".join(f"{e.path}: {e.message}" for e in errors)
            return False, f"Payload validation error [{topic}]: {msg}"
        if topic == "demand" and (load := data["total_load_mw"]) is not None:
            try:
                valid_load = math.isfinite(load) and load >= 0
            except OverflowError:
                valid_load = False
            if not valid_load:
                return False, "total_load_mw must be finite and nonnegative"
        return True, None

    def validate_event(self, topic: str, event: dict[str, Any]) -> tuple[bool, str | None]:

        ok_env, err_env = self.validate_envelope(event)
        if not ok_env:
            return False, err_env

        data = event.get("data")
        if not isinstance(data, dict):
            return False, "Field 'data' harus berupa JSON object"

        ok_payload, err_payload = self.validate_payload(topic, data)
        if not ok_payload:
            return False, err_payload

        if topic == "weather":
            if data["city"] != event.get("partition_key"):
                return False, "Weather city must match partition_key"
            if data["datetime"] != event.get("event_time"):
                return False, "Weather datetime must match event_time"
            for metric in ("temperature_2m", "relative_humidity_2m", "precipitation"):
                value = data[metric]
                if value is not None and not math.isfinite(value):
                    return False, f"Weather metric {metric} must be finite or null"

        return True, None

_GLOBAL_VALIDATOR: SchemaValidator | None = None

def get_validator(schemas_dir: Path | str | None = None) -> SchemaValidator:
    global _GLOBAL_VALIDATOR
    if _GLOBAL_VALIDATOR is None or schemas_dir is not None:
        _GLOBAL_VALIDATOR = SchemaValidator(schemas_dir)
    return _GLOBAL_VALIDATOR
