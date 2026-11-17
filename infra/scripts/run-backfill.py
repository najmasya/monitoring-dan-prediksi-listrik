from __future__ import annotations

import argparse
import json
import logging
import os
import sys

import requests

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")
logger = logging.getLogger("backfill_runner")

def run_via_http(
    base_url: str,
    token: str,
    start_date: str,
    end_date: str,
    chunk_days: int = 7,
    dataset: str = "all",
) -> dict:
    url = f"{base_url.rstrip('/')}/backfill"
    headers = {"X-Token": token, "Content-Type": "application/json"}
    payload = {
        "dataset": dataset,
        "start_date": start_date,
        "end_date": end_date,
        "chunk_days": chunk_days,
    }
    logger.info("Mengirim request backfill ke %s...", url)
    resp = requests.post(url, json=payload, headers=headers, timeout=300)
    resp.raise_for_status()
    return resp.json()

def run_in_process(
    start_date: str,
    end_date: str,
    chunk_days: int = 7,
    dataset: str = "all",
) -> dict:
    logger.info("Mengeksekusi backfill in-process secara langsung...")
    from services.batch_ingest.app.backfill import execute_backfill

    return execute_backfill(
        start_date=start_date,
        end_date=end_date,
        chunk_days=chunk_days,
        dataset=dataset,
    )

def main() -> None:
    parser = argparse.ArgumentParser(description="Operator Historical Backfill Tool (Laptop 1 - Node A)")
    parser.add_argument("--start", required=True, help="Tanggal mulai (contoh: 2024-01-01 atau 2024-01-01T00:00:00Z)")
    parser.add_argument("--end", required=True, help="Tanggal akhir (contoh: 2024-01-14 atau 2024-01-14T23:59:59Z)")
    parser.add_argument("--chunk-days", type=int, default=7, help="Ukuran interval hari per batch chunk (default: 7)")
    parser.add_argument("--dataset", default="all", choices=["all", "demand", "fuel_generation"])
    parser.add_argument(
        "--url",
        default=os.getenv("BATCH_INGEST_URL", "http://localhost:8081"),
        help="URL service batch_ingest",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("JOB_RUNNER_TOKEN", "dev-secret-token-123456"),
        help="Token otentikasi X-Token",
    )
    parser.add_argument(
        "--in-process",
        action="store_true",
        help="Jalankan in-process langsung tanpa melalui server HTTP",
    )

    args = parser.parse_args()

    try:
        if args.in_process:
            result = run_in_process(
                start_date=args.start,
                end_date=args.end,
                chunk_days=args.chunk_days,
                dataset=args.dataset,
            )
        else:
            try:
                result = run_via_http(
                    base_url=args.url,
                    token=args.token,
                    start_date=args.start,
                    end_date=args.end,
                    chunk_days=args.chunk_days,
                    dataset=args.dataset,
                )
            except Exception as http_err:
                logger.warning(
                    "Gagal menghubungi server HTTP (%s: %s). Beralih ke in-process execution.",
                    args.url,
                    http_err,
                )
                result = run_in_process(
                    start_date=args.start,
                    end_date=args.end,
                    chunk_days=args.chunk_days,
                    dataset=args.dataset,
                )

        logger.info("HASIL BACKFILL:")
        print(json.dumps(result, indent=2))
        sys.exit(0)
    except Exception as exc:
        logger.error("Backfill gagal dieksekusi: %s", exc, exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()
