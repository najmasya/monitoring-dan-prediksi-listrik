from __future__ import annotations

import datetime
from typing import Any

STANDARD_FUEL_SOURCES = [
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

def current_utc_iso() -> str:

    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")

def normalize_iso8601(dt_val: str | datetime.datetime) -> str:

    if isinstance(dt_val, datetime.datetime):
        if dt_val.tzinfo is None:
            dt_val = dt_val.replace(tzinfo=datetime.timezone.utc)
        else:
            dt_val = dt_val.astimezone(datetime.timezone.utc)
        return dt_val.isoformat().replace("+00:00", "Z")

    val_str = str(dt_val).strip()
    if " " in val_str and "T" not in val_str:
        val_str = val_str.replace(" ", "T")

    try:
        cleaned = val_str.replace("Z", "+00:00")
        parsed = datetime.datetime.fromisoformat(cleaned)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        else:
            parsed = parsed.astimezone(datetime.timezone.utc)
        return parsed.isoformat().replace("+00:00", "Z")
    except ValueError as exc:
        raise ValueError(f"Format datetime tidak valid: '{dt_val}'") from exc

def generate_event_id(topic: str, zone: str, event_time_iso: str) -> str:

    normalized_time = event_time_iso.replace(":", "-")
    return f"{topic}:{zone}:{normalized_time}"

def build_envelope(
    topic: str,
    zone: str,
    event_time: str,
    data: dict[str, Any],
    ingest_time: str | None = None,
    payload_version: str = "1.0.0",
    source: str = "electricity_maps_replay",
    stream_type: str = "replay",
) -> dict[str, Any]:

    event_time_clean = normalize_iso8601(event_time)
    ingest_time_clean = ingest_time or current_utc_iso()
    partition_key = str(zone).strip()
    event_id = generate_event_id(topic, partition_key, event_time_clean)

    return {
        "event_id": event_id,
        "event_time": event_time_clean,
        "ingest_time": ingest_time_clean,
        "payload_version": payload_version,
        "source": source,
        "partition_key": partition_key,
        "stream_type": stream_type,
        "data": data,
    }

def build_demand_event(
    zone: str,
    event_time: str,
    total_load_mw: float | None,
    ingest_time: str | None = None,
    payload_version: str = "1.0.0",
    source: str = "electricity_maps_replay",
    stream_type: str = "replay",
) -> dict[str, Any]:

    clean_time = normalize_iso8601(event_time)
    data = {
        "datetime": clean_time,
        "zone": str(zone).strip(),
        "total_load_mw": float(total_load_mw) if total_load_mw is not None else None,
        "unit": "MW",
    }
    return build_envelope(
        topic="demand",
        zone=zone,
        event_time=clean_time,
        data=data,
        ingest_time=ingest_time,
        payload_version=payload_version,
        source=source,
        stream_type=stream_type,
    )

def build_generation_event(
    zone: str,
    event_time: str,
    fuel_values: dict[str, float | None],
    explicit_total_mw: float | None = None,
    ingest_time: str | None = None,
    payload_version: str = "1.0.0",
    source: str = "electricity_maps_replay",
    stream_type: str = "replay",
) -> dict[str, Any]:

    clean_time = normalize_iso8601(event_time)

    available_sources: list[str] = []
    unavailable_sources: list[str] = []
    sum_available = 0.0

    for fuel in STANDARD_FUEL_SOURCES:
        val = fuel_values.get(fuel)
        if val is not None:
            available_sources.append(fuel)
            sum_available += float(val)
        else:
            unavailable_sources.append(fuel)

    if explicit_total_mw is not None:
        total_generation_mw = float(explicit_total_mw)
        is_partial = False
        calc_method = "reported_explicit_total_generation"
    elif available_sources:
        total_generation_mw = round(sum_available, 3)
        is_partial = len(unavailable_sources) > 0
        calc_method = (
            "sum_of_available_fuel_generation_excluding_storage_and_flows"
            + ("_partial" if is_partial else "_complete")
        )
    else:
        total_generation_mw = None
        is_partial = False
        calc_method = "no_generation_sources_available"

    data = {
        "datetime": clean_time,
        "zone": str(zone).strip(),
        "total_generation_mw": total_generation_mw,
        "is_partial": is_partial,
        "available_sources": available_sources,
        "unavailable_sources": unavailable_sources,
        "calculation_method": calc_method,
        "unit": "MW",
    }
    return build_envelope(
        topic="generation",
        zone=zone,
        event_time=clean_time,
        data=data,
        ingest_time=ingest_time,
        payload_version=payload_version,
        source=source,
        stream_type=stream_type,
    )

def build_fuel_generation_event(
    zone: str,
    event_time: str,
    production_values: dict[str, float | None],
    storage_values: dict[str, float | None] | None = None,
    flow_values: dict[str, float | None] | None = None,
    ingest_time: str | None = None,
    payload_version: str = "1.0.0",
    source: str = "electricity_maps_replay",
    stream_type: str = "replay",
) -> dict[str, Any]:

    clean_time = normalize_iso8601(event_time)

    production: dict[str, float | None] = {}
    for fuel in STANDARD_FUEL_SOURCES:
        raw_val = production_values.get(fuel)
        production[fuel] = float(raw_val) if raw_val is not None else None

    storage: dict[str, float | None] = {}
    if storage_values:
        for k, v in storage_values.items():
            storage[k] = float(v) if v is not None else None
    else:
        storage = {"hydro_storage": None, "battery_storage": None}

    flows: dict[str, float | None] = {}
    if flow_values:
        for k, v in flow_values.items():
            flows[k] = float(v) if v is not None else None
    else:
        flows = {"net_flow": None}

    data = {
        "datetime": clean_time,
        "zone": str(zone).strip(),
        "unit": "MW",
        "production": production,
        "storage": storage,
        "flows": flows,
    }
    return build_envelope(
        topic="fuel_generation",
        zone=zone,
        event_time=clean_time,
        data=data,
        ingest_time=ingest_time,
        payload_version=payload_version,
        source=source,
        stream_type=stream_type,
    )

def build_dlq_event(
    original_record: Any,
    error: str,
    failed_stage: str,
    event_time: str | None = None,
    target_topic: str | None = None,
    zone: str = "UNKNOWN",
    ingest_time: str | None = None,
    payload_version: str = "1.0.0",
    source: str = "electricity_maps_replay",
    stream_type: str = "replay",
) -> dict[str, Any]:

    ingest_time_clean = ingest_time or current_utc_iso()

    envelope_event_time = ingest_time_clean
    clean_event_time = None
    if event_time:
        try:
            clean_event_time = normalize_iso8601(event_time)
            envelope_event_time = clean_event_time
        except Exception:
            clean_event_time = str(event_time)
            envelope_event_time = ingest_time_clean

    data = {
        "original_record": original_record,
        "error": str(error),
        "failed_stage": str(failed_stage),
        "event_time": clean_event_time,
        "ingest_time": ingest_time_clean,
        "source": source,
        "target_topic": target_topic,
    }

    return build_envelope(
        topic="dlq",
        zone=zone,
        event_time=envelope_event_time,
        data=data,
        ingest_time=ingest_time_clean,
        payload_version=payload_version,
        source=source,
        stream_type=stream_type,
    )
