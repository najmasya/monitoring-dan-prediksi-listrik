from __future__ import annotations

import datetime
import logging
from typing import Any, Callable

logger = logging.getLogger("backfill_engine")

def parse_date_to_utc(date_str: str, is_end: bool = False) -> datetime.datetime:

    val = date_str.strip()
    if len(val) == 10 and "T" not in val and " " not in val:
        val = f"{val}T23:59:59Z" if is_end else f"{val}T00:00:00Z"
    elif " " in val:
        val = val.replace(" ", "T")
    if not val.endswith("Z") and "+" not in val:
        val = f"{val}Z"

    cleaned = val.replace("Z", "+00:00")
    parsed = datetime.datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.astimezone(datetime.timezone.utc)

def generate_date_chunks(
    start_date: str,
    end_date: str,
    chunk_days: int = 7,
) -> list[tuple[str, str]]:

    if chunk_days <= 0:
        raise ValueError("chunk_days harus lebih besar dari 0.")

    start_dt = parse_date_to_utc(start_date, is_end=False)
    end_dt = parse_date_to_utc(end_date, is_end=True)

    if start_dt > end_dt:
        raise ValueError(f"start_date ({start_date}) tidak boleh lebih besar dari end_date ({end_date}).")

    chunks: list[tuple[str, str]] = []
    curr = start_dt

    while curr <= end_dt:

        chunk_end = min(
            curr + datetime.timedelta(days=chunk_days) - datetime.timedelta(seconds=1),
            end_dt,
        )

        start_iso = curr.isoformat().replace("+00:00", "Z")
        end_iso = chunk_end.isoformat().replace("+00:00", "Z")
        chunks.append((start_iso, end_iso))

        curr = curr + datetime.timedelta(days=chunk_days)

    return chunks

def execute_backfill(
    start_date: str,
    end_date: str,
    chunk_days: int = 7,
    dataset: str = "all",
    ingest_runner_fn: Callable[..., dict[str, Any]] | None = None,
    **kwargs: Any,
) -> dict[str, Any]:

    chunks = generate_date_chunks(start_date=start_date, end_date=end_date, chunk_days=chunk_days)
    logger.info(
        "Memulai backfill dari %s sampai %s (%d chunks, ukuran %d hari per chunk)...",
        start_date,
        end_date,
        len(chunks),
        chunk_days,
    )

    if ingest_runner_fn is None:
        from .main import run_batch_ingestion
        ingest_runner_fn = run_batch_ingestion

    chunk_summaries: list[dict[str, Any]] = []
    total_rows = 0

    for idx, (c_start, c_end) in enumerate(chunks, 1):
        clean_tag = f"{c_start[:10].replace('-', '')}_{c_end[:10].replace('-', '')}"
        chunk_batch_id = f"backfill_{clean_tag}"

        logger.info(
            "[%d/%d] Mengeksekusi chunk %s s/d %s (batch_id: %s)...",
            idx,
            len(chunks),
            c_start,
            c_end,
            chunk_batch_id,
        )

        res = ingest_runner_fn(
            dataset=dataset,
            start_date=c_start,
            end_date=c_end,
            batch_id=chunk_batch_id,
            **kwargs,
        )

        chunk_rows = res.get("total_rows_ingested", 0)
        total_rows += chunk_rows

        chunk_summaries.append({
            "chunk_index": idx,
            "start_date": c_start,
            "end_date": c_end,
            "batch_id": res.get("batch_id"),
            "rows_ingested": chunk_rows,
            "datasets": res.get("datasets_processed", []),
        })

    logger.info("Backfill selesai. Total chunk: %d, Total baris: %d", len(chunks), total_rows)

    return {
        "status": "success",
        "operation": "backfill",
        "start_date": start_date,
        "end_date": end_date,
        "chunk_days": chunk_days,
        "total_chunks": len(chunks),
        "total_rows_ingested": total_rows,
        "chunk_summaries": chunk_summaries,
    }
