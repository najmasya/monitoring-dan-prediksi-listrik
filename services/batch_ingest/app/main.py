from __future__ import annotations

import argparse
import datetime
import json
import logging
import sys
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel

from .client import ElectricityMapsClient
from .config import Settings, get_settings
from .storage import RawStorageManager

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("batch_ingest")

app = FastAPI(
    title="batch_ingest",
    description="Batch Ingestion Service untuk telemetri & data historis Electricity Maps",
    version="1.0.0",
)

class IngestRequest(BaseModel):
    dataset: str = "all"
    start_date: str | None = None
    end_date: str | None = None
    batch_id: str | None = None
    chunk_days: int = 7

def verify_token(x_token: str | None = Header(None, alias="X-Token")) -> str:
    settings = get_settings()
    expected = settings.job_runner_token
    if not x_token or x_token != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Header 'X-Token' tidak valid atau tidak disertakan.",
        )
    return x_token

STANDARD_FUELS = (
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
)


def _to_float(val: Any) -> float | None:
    if val in (None, "", "NaN", "null"):
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def _build_bronze_parquet_rows(
    demand_items: list[dict[str, Any]],
    fuel_items: list[dict[str, Any]],
    carbon_items: list[dict[str, Any]],
    renewable_items: list[dict[str, Any]],
    sample_items: list[dict[str, Any]],
    default_zone: str,
) -> list[dict[str, Any]]:
    """Flatten Electricity Maps raw records into the Bronze Parquet schema expected by Node B silver.py."""
    by_key: dict[tuple[str, str], dict[str, Any]] = {}

    def _entry(dt: str, zone: str) -> dict[str, Any]:
        key = (dt, zone)
        if key not in by_key:
            row: dict[str, Any] = {
                "datetime": dt,
                "zone": zone,
                "total_load_mw": None,
                "carbonIntensity": None,
                "renewable_share_pct": None,
            }
            for fuel in STANDARD_FUELS:
                row[f"mix_{fuel}"] = None
            by_key[key] = row
        return by_key[key]

    for item in demand_items:
        dt = item.get("datetime")
        if not dt:
            continue
        zone = str(item.get("zone") or default_zone)
        row = _entry(dt, zone)
        row["total_load_mw"] = _to_float(item.get("value") if "value" in item else item.get("total_load_mw"))

    for item in fuel_items:
        dt = item.get("datetime")
        if not dt:
            continue
        zone = str(item.get("zone") or default_zone)
        row = _entry(dt, zone)
        mix = item.get("mix") if isinstance(item.get("mix"), dict) else {}
        for fuel in STANDARD_FUELS:
            if fuel in mix:
                row[f"mix_{fuel}"] = _to_float(mix.get(fuel))

    for item in carbon_items:
        dt = item.get("datetime")
        if not dt:
            continue
        zone = str(item.get("zone") or default_zone)
        if (dt, zone) in by_key:
            by_key[(dt, zone)]["carbonIntensity"] = _to_float(item.get("carbonIntensity"))

    for item in renewable_items:
        dt = item.get("datetime")
        if not dt:
            continue
        zone = str(item.get("zone") or default_zone)
        if (dt, zone) in by_key:
            by_key[(dt, zone)]["renewable_share_pct"] = _to_float(item.get("value"))

    if not by_key and sample_items:
        for item in sample_items:
            dt = item.get("datetime")
            if not dt:
                continue
            zone = str(item.get("zone") or default_zone)
            row = _entry(dt, zone)
            row["total_load_mw"] = _to_float(item.get("total_load_mw"))
            for fuel in STANDARD_FUELS:
                if fuel in item:
                    row[f"mix_{fuel}"] = _to_float(item.get(fuel))

    return [by_key[k] for k in sorted(by_key.keys())]


def run_batch_ingestion(
    dataset: str = "all",
    start_date: str | None = None,
    end_date: str | None = None,
    batch_id: str | None = None,
    explicit_ingest_time: str | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:

    cfg = settings or get_settings()
    client = ElectricityMapsClient(cfg)
    storage = RawStorageManager(cfg)

    try:
        raw_bundle = client.load_historical_batch_raw()
        logger.info("Berhasil memuat bundle batch mentah dari '%s'", cfg.maps_batch_file)
    except Exception as exc:
        logger.warning("Gagal memuat batch_raw.json (%s). Menggunakan dataset replay.", exc)
        raw_bundle = {"sample": client.fetch_replay_records()}

    results = {}
    active_batch_id = batch_id or f"batch_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S')}"

    demand_data = raw_bundle.get("total-load/past-range", {}).get("data", [])
    fuel_section = raw_bundle.get("electricity-mix/past-range", {})
    fuel_data = fuel_section.get("data", [])
    default_zone = str(fuel_section.get("zone") or cfg.maps_zone)
    carbon_data = raw_bundle.get("carbon-intensity/past-range", {}).get("data", [])
    renewables_data = raw_bundle.get("renewable-energy/past-range", {}).get("data", [])
    sample_data = raw_bundle.get("sample", [])

    def _filter_dates(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not start_date and not end_date:
            return records
        filtered = []
        for r in records:
            dt = r.get("datetime")
            if dt:
                if start_date and dt < start_date:
                    continue
                if end_date and dt > end_date:
                    continue
            filtered.append(r)
        return filtered

    target_datasets = ["demand", "fuel_generation"] if dataset == "all" else (
        [] if dataset == "weather" else [dataset]
    )
    filtered_by_ds: dict[str, list[dict[str, Any]]] = {}

    for ds in target_datasets:
        if ds == "demand":
            items = _filter_dates(demand_data)
        elif ds in ("fuel_generation", "electricity-mix"):
            items = _filter_dates(fuel_data)
        elif ds == "carbon":
            items = _filter_dates(carbon_data)
        elif ds == "renewable":
            items = _filter_dates(renewables_data)
        else:
            items = _filter_dates(sample_data)

        filtered_by_ds[ds] = items
        res = storage.save_batch(
            records=items,
            dataset_name=ds,
            batch_id=f"{active_batch_id}_{ds}",
            source="electricity_maps",
            explicit_row_count=len(items),
            explicit_ingest_time=explicit_ingest_time,
        )
        results[ds] = res

    parquet_res: dict[str, Any] | None = None
    if target_datasets:
        parquet_rows = _build_bronze_parquet_rows(
            demand_items=filtered_by_ds.get("demand", []),
            fuel_items=filtered_by_ds.get("fuel_generation") or filtered_by_ds.get("electricity-mix", []),
            carbon_items=_filter_dates(carbon_data) if dataset == "all" else filtered_by_ds.get("carbon", []),
            renewable_items=_filter_dates(renewables_data) if dataset == "all" else filtered_by_ds.get("renewable", []),
            sample_items=filtered_by_ds.get(dataset, []) if sample_data else [],
            default_zone=default_zone,
        )
        parquet_res = storage.save_bronze_parquet(
            rows=parquet_rows,
            batch_id=active_batch_id,
            source="electricity_maps",
            explicit_ingest_time=explicit_ingest_time,
        )

    weather_res: dict[str, Any] | None = None
    if dataset in ("all", "weather"):
        from .weather_history import extract_electricity_date_range, run_weather_historical_ingestion

        inferred_start, inferred_end = extract_electricity_date_range(
            filtered_by_ds.get("demand", []) or demand_data,
            sample_data,
        )
        w_start = (start_date[:10] if start_date else None) or inferred_start
        w_end = (end_date[:10] if end_date else None) or inferred_end
        if w_start and w_end:
            try:
                weather_res = run_weather_historical_ingestion(
                    start_date=w_start,
                    end_date=w_end,
                    batch_id=active_batch_id,
                    settings=cfg,
                    storage=storage,
                )
                results["weather_hourly"] = weather_res
            except Exception as exc:
                logger.warning("Gagal ingest historis Open-Meteo (%s → %s): %s", w_start, w_end, exc)
                weather_res = {"status": "failed", "error": str(exc), "start_date": w_start, "end_date": w_end}

    return {
        "status": "success",
        "batch_id": active_batch_id,
        "datasets_processed": list(results.keys()),
        "total_rows_ingested": sum(r.get("row_count", 0) for r in results.values()),
        "results": results,
        "parquet": parquet_res,
        "weather": weather_res,
    }

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "batch_ingest"}

@app.post("/run")
def trigger_batch(
    payload: IngestRequest | None = None,
    _token: str = Depends(verify_token),
) -> dict[str, Any]:
    req = payload or IngestRequest()
    try:
        result = run_batch_ingestion(
            dataset=req.dataset,
            start_date=req.start_date,
            end_date=req.end_date,
            batch_id=req.batch_id,
        )
        return result
    except Exception as exc:
        logger.error("Batch ingest execution failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc)) from exc

@app.post("/backfill")
def trigger_backfill(
    payload: IngestRequest,
    _token: str = Depends(verify_token),
) -> dict[str, Any]:
    from .backfill import execute_backfill

    if payload.start_date and payload.end_date:
        return execute_backfill(
            start_date=payload.start_date,
            end_date=payload.end_date,
            chunk_days=payload.chunk_days,
            dataset=payload.dataset,
            ingest_runner_fn=run_batch_ingestion,
        )
    return trigger_batch(payload=payload, _token=_token)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CLI Runner Batch Ingestion & Backfill Laptop 1")
    parser.add_argument("--run", action="store_true", help="Jalankan batch ingest langsung via CLI")
    parser.add_argument("--backfill", action="store_true", help="Jalankan proses backfill rentang tanggal")
    parser.add_argument("--dataset", default="all", choices=["all", "demand", "fuel_generation", "carbon", "renewable", "weather"])
    parser.add_argument("--start", default=None, help="Filter tanggal mulai (ISO UTC)")
    parser.add_argument("--end", default=None, help="Filter tanggal akhir (ISO UTC)")
    parser.add_argument("--chunk-days", type=int, default=7, help="Ukuran chunk hari untuk backfill")
    parser.add_argument("--batch-id", default=None, help="Custom batch ID")
    parser.add_argument("--schedule", action="store_true", help="Jalankan standalone daemon scheduler")
    parser.add_argument("--interval-minutes", type=float, default=60.0, help="Interval scheduler (menit)")
    parser.add_argument("--serve", action="store_true", help="Jalankan uvicorn server")
    args = parser.parse_args()

    if args.run:
        output = run_batch_ingestion(
            dataset=args.dataset,
            start_date=args.start,
            end_date=args.end,
            batch_id=args.batch_id,
        )
        print(json.dumps(output, indent=2))
        sys.exit(0)
    elif args.backfill:
        if not args.start or not args.end:
            print("Error: Argumen --start dan --end wajib disertakan untuk --backfill.")
            sys.exit(1)
        from .backfill import execute_backfill

        output = execute_backfill(
            start_date=args.start,
            end_date=args.end,
            chunk_days=args.chunk_days,
            dataset=args.dataset,
            ingest_runner_fn=run_batch_ingestion,
        )
        print(json.dumps(output, indent=2))
        sys.exit(0)
    elif args.schedule:
        from .scheduler import BatchSchedulerDaemon

        daemon = BatchSchedulerDaemon(
            interval_seconds=args.interval_minutes * 60.0,
            dataset=args.dataset,
        )
        daemon.start()
    elif args.serve:
        import uvicorn

        cfg = get_settings()
        uvicorn.run(app, host="0.0.0.0", port=cfg.port)
