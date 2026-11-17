from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any, Generator

logger = logging.getLogger("replay_engine")

STANDARD_FUELS = [
    "coal",
    "gas",
    "solar",
    "hydro",
    "geothermal",
    "biomass",
    "wind",
    "oil",
    "nuclear",
    "unknown",
]

def resolve_data_file(file_path: str | Path) -> Path:

    p = Path(file_path)
    if p.is_absolute() and p.exists():
        return p

    candidates = [
        Path.cwd() / p,
        Path(__file__).resolve().parents[3] / p,
        Path(__file__).resolve().parents[2] / p,
        Path("/srv") / p,
        Path("/srv/data") / p.name,
    ]
    for c in candidates:
        if c.exists():
            return c

    for root in [Path.cwd(), Path(__file__).resolve().parents[3], Path("/srv")]:
        alt = root / "data" / p.name
        if alt.exists():
            return alt

    raise FileNotFoundError(f"File dataset '{file_path}' tidak ditemukan di lokasi mana pun.")

def _safe_float(val: Any) -> float | None:

    if val in (None, "", "NaN", "null"):
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None

def _read_csv_records(path: Path) -> Generator[dict[str, Any], None, None]:

    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            dt = row.get("datetime")
            if not dt:
                continue
            zone = row.get("zone", "ID")

            total_load_raw = row.get("total_load_mw")
            total_load = _safe_float(total_load_raw)

            fuel_mix: dict[str, float | None] = {}
            for fuel in STANDARD_FUELS:
                fuel_mix[fuel] = _safe_float(row.get(fuel))

            storage = {
                "hydro_storage": _safe_float(row.get("hydro_storage")),
                "battery_storage": _safe_float(row.get("battery_storage")),
            }
            flows = {
                "net_flow": _safe_float(row.get("net_flow")),
            }

            yield {
                "datetime": dt,
                "zone": zone,
                "total_load_mw": total_load,
                "fuel_mix": fuel_mix,
                "storage": storage,
                "flows": flows,
                "source": "electricity_maps_csv_replay",
            }

def _read_json_records(path: Path) -> Generator[dict[str, Any], None, None]:

    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)

    total_load_obj = data.get("total-load/past-range", {})
    mix_obj = data.get("electricity-mix/past-range", {})

    load_data = total_load_obj.get("data", []) if isinstance(total_load_obj, dict) else []
    mix_data = mix_obj.get("data", []) if isinstance(mix_obj, dict) else []

    mix_by_time: dict[str, dict[str, Any]] = {}
    for m in mix_data:
        dt = m.get("datetime")
        if dt:
            mix_by_time[dt] = m

    for item in load_data:
        dt = item.get("datetime")
        if not dt:
            continue
        zone = item.get("zone", "ID")
        val = item.get("value")
        total_load = _safe_float(val)

        mix_entry = mix_by_time.get(dt, {})
        raw_mix = mix_entry.get("mix", {}) if isinstance(mix_entry, dict) else {}

        fuel_mix: dict[str, float | None] = {}
        for fuel in STANDARD_FUELS:
            fuel_mix[fuel] = _safe_float(raw_mix.get(fuel))

        h_storage = raw_mix.get("hydro storage")
        b_storage = raw_mix.get("battery storage")
        f_flows = raw_mix.get("flows")

        storage = {
            "hydro_storage": _safe_float(h_storage.get("charge")) if isinstance(h_storage, dict) else None,
            "battery_storage": _safe_float(b_storage.get("charge")) if isinstance(b_storage, dict) else None,
        }
        flows = {
            "net_flow": None,
        }
        if isinstance(f_flows, dict):
            imp = _safe_float(f_flows.get("imports"))
            exp = _safe_float(f_flows.get("exports"))
            if imp is not None or exp is not None:
                flows["net_flow"] = (imp or 0.0) - (exp or 0.0)

        yield {
            "datetime": dt,
            "zone": zone,
            "total_load_mw": total_load,
            "fuel_mix": fuel_mix,
            "storage": storage,
            "flows": flows,
            "source": "electricity_maps_batch_replay",
        }

def read_replay_records(file_path: str | Path) -> Generator[dict[str, Any], None, None]:

    resolved_path = resolve_data_file(file_path)
    logger.info("Membuka file replay: %s", resolved_path)

    if resolved_path.suffix.lower() == ".json":
        yield from _read_json_records(resolved_path)
    elif resolved_path.suffix.lower() == ".csv":
        yield from _read_csv_records(resolved_path)
    else:
        raise ValueError(f"Ekstensi file replay tidak didukung: {resolved_path.suffix}")
