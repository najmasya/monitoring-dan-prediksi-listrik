#!/usr/bin/env python3
"""Smoke test POST /predict pada Inference API Node D.

Payload yang dikirim sama persis dengan yang dipakai consumer Node A
(``event_id, datetime, total_load_mw, zone``). Dengan ``--verify`` script juga
mengecek bahwa baris benar-benar masuk ke ``stream.fact_prediction``.

Contoh:
    python infra/scripts/smoke-predict.py
    python infra/scripts/smoke-predict.py --verify
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.path.join(os.getcwd(), ".env"), os.path.abspath(os.path.join(here, "..", "..", ".env"))):
        if os.path.exists(path):
            load_dotenv(path)
            return


def _verify_db(event_id: str) -> int:
    try:
        import psycopg
    except ImportError:
        print("psycopg tidak terpasang; lewati verifikasi DB.")
        return 0

    conninfo = (
        f"host={os.getenv('NODE_D_TS_IP', '127.0.0.1')} port=5432 "
        f"dbname={os.getenv('SERVING_DB_NAME', 'serving')} "
        f"user={os.getenv('SERVING_DB_ADMIN_USER', 'postgres')} "
        f"password={os.getenv('SERVING_DB_ADMIN_PASSWORD', '')} connect_timeout=5"
    )
    try:
        with psycopg.connect(conninfo) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT input_record_id, model_version, value, status, predicted_at,"
                    " event_ts, target_ts, input_value, latency_ms, error_message"
                    " FROM stream.fact_prediction WHERE input_record_id = %s"
                    " ORDER BY predicted_at DESC LIMIT 1",
                    (event_id,),
                )
                row = cur.fetchone()
    except Exception as exc:  # noqa: BLE001
        print(f"Verifikasi DB gagal: {exc}")
        return 1

    if row:
        print(f"VERIFIED fact_prediction: {row}")
        return 0
    print("TIDAK ADA baris fact_prediction untuk event_id ini.")
    return 1


def main() -> int:
    _load_env()
    parser = argparse.ArgumentParser(description="Smoke test Inference API Node D")
    parser.add_argument("--host", default=os.getenv("NODE_D_TS_IP", "127.0.0.1"))
    parser.add_argument("--port", default=os.getenv("INFERENCE_PORT", "8000"))
    parser.add_argument("--zone", default=os.getenv("ELECTRICITY_MAPS_ZONE", "ID"))
    parser.add_argument("--load", type=float, default=24500.0, help="total_load_mw")
    parser.add_argument("--verify", action="store_true", help="cek baris di fact_prediction")
    args = parser.parse_args()

    import requests

    now = datetime.now(timezone.utc).replace(microsecond=0)
    payload = {
        "event_id": f"demand:{args.zone}:{now.strftime('%Y-%m-%dT%H-%M-%SZ')}",
        "datetime": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_load_mw": args.load,
        "zone": args.zone,
    }
    url = f"http://{args.host}:{args.port}/predict"
    print(f"POST {url}")
    print(f"  payload={json.dumps(payload)}")

    try:
        resp = requests.post(url, json=payload, timeout=10)
    except Exception as exc:  # noqa: BLE001
        print(f"GAGAL koneksi: {exc}", file=sys.stderr)
        return 1

    print(f"HTTP {resp.status_code}: {resp.text}")
    if resp.status_code not in (200, 201):
        return 1

    if args.verify:
        return _verify_db(payload["event_id"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
