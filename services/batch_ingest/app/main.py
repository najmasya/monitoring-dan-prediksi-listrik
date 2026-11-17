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
    fuel_data = raw_bundle.get("electricity-mix/past-range", {}).get("data", [])
    carbon_data = raw_bundle.get("carbon-intensity/past-range", {}).get("data", [])
    renewables_data = raw_bundle.get("renewable-energy/past-range", {}).get("data", [])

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

    target_datasets = ["demand", "fuel_generation"] if dataset == "all" else [dataset]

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
            items = _filter_dates(raw_bundle.get("sample", []))

        res = storage.save_batch(
            records=items,
            dataset_name=ds,
            batch_id=f"{active_batch_id}_{ds}",
            source="electricity_maps",
            explicit_row_count=len(items),
            explicit_ingest_time=explicit_ingest_time,
        )
        results[ds] = res

    return {
        "status": "success",
        "batch_id": active_batch_id,
        "datasets_processed": list(results.keys()),
        "total_rows_ingested": sum(r["row_count"] for r in results.values()),
        "results": results,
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
    parser.add_argument("--dataset", default="all", choices=["all", "demand", "fuel_generation"])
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
