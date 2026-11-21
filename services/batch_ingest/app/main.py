"""Ingest data Electricity Maps (batch + streaming polling).

Versi script biasa dari notebook ingestmaps.ipynb (tanpa ketergantungan Colab).

Persiapan:
    pip install requests pandas
    # Windows PowerShell:
    $env:ELECTRICITY_MAPS_TOKEN = "token_anda"
    # Linux/macOS:
    export ELECTRICITY_MAPS_TOKEN="token_anda"
    # atau taruh ELECTRICITY_MAPS_TOKEN=... di file .env (butuh: pip install python-dotenv)

Jalankan:
    python ingestmaps.py
"""

import json
import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

try:  # opsional: baca .env jika python-dotenv terpasang
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# ---------------------------------------------------------------------------
# KONFIGURASI
# ---------------------------------------------------------------------------
BASE_URL = "https://api.electricitymaps.com/v4"
ZONE = os.getenv("ELECTRICITY_MAPS_ZONE", "ID")  # zona percobaan
OUTPUT_DIR = "electricity_maps_output"

BATCH_DAYS = 2
BATCH_ENDPOINTS = [
    "electricity-mix/past-range",
    "carbon-intensity/past-range",
    "renewable-energy/past-range",
    "total-load/past-range",
]

POLLING_INTERVAL = 60  # detik
MAX_CYCLES = 3
STREAM_ENDPOINTS = [
    "electricity-mix/latest",
    "carbon-intensity/latest",
    "renewable-energy/latest",
    "total-load/latest",
]

MIX_COLUMNS = [
    "datetime",
    "mix_nuclear",
    "mix_geothermal",
    "mix_biomass",
    "mix_coal",
    "mix_wind",
    "mix_solar",
    "mix_hydro",
    "mix_gas",
    "mix_oil",
    "mix_unknown",
    "mix_hydro storage_charge",
    "mix_hydro storage_discharge",
    "mix_battery storage_charge",
    "mix_battery storage_discharge",
    "mix_flows_exports",
    "mix_flows_imports",
]


def get_headers() -> dict:
    token = os.getenv("ELECTRICITY_MAPS_TOKEN")
    if not token:
        raise ValueError(
            "ELECTRICITY_MAPS_TOKEN belum diset sebagai environment variable."
        )
    return {"auth-token": token, "Accept": "application/json"}


# ---------------------------------------------------------------------------
# HELPER API
# ---------------------------------------------------------------------------
def get_electricity_data(endpoint, headers, params=None):
    url = f"{BASE_URL}/{endpoint}"
    try:
        response = requests.get(url, headers=headers, params=params, timeout=60)
        print(f"{endpoint} | Status: {response.status_code}")

        if response.status_code != 200:
            print(response.text[:1000])
            return None

        return response.json()

    except requests.exceptions.RequestException as e:
        print("Request error:", e)
        return None


def response_to_dataframe(result) -> pd.DataFrame:
    if result is None:
        return pd.DataFrame()

    if isinstance(result, dict):
        records = result.get("data")
        if isinstance(records, list):
            return pd.json_normalize(records, sep="_")
        return pd.json_normalize([result], sep="_")

    if isinstance(result, list):
        return pd.json_normalize(result, sep="_")

    return pd.DataFrame()


# ---------------------------------------------------------------------------
# VALIDASI ZONA
# ---------------------------------------------------------------------------
def validate_zone(headers) -> None:
    zones_result = get_electricity_data("zones", headers)
    if zones_result is None:
        raise RuntimeError("Gagal mengambil daftar zona.")

    zones_list = (
        list(zones_result.values())
        if isinstance(zones_result, dict)
        else zones_result
    )
    zones_df = pd.DataFrame(zones_list)

    if "zoneKey" not in zones_df.columns:
        raise ValueError("Struktur respons daftar zona tidak sesuai.")

    us_zones = zones_df[zones_df["zoneKey"].str.startswith("US-", na=False)]
    print(us_zones.head(20).to_string())

    if ZONE not in zones_df["zoneKey"].values:
        raise ValueError(f"Zona {ZONE} tidak ditemukan. Pilih zona dari tabel.")

    print("Zona berhasil ditemukan.")


# ---------------------------------------------------------------------------
# BATCH
# ---------------------------------------------------------------------------
def run_batch(headers) -> pd.DataFrame:
    end_time = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_time = end_time - timedelta(days=BATCH_DAYS)

    params = {
        "zone": ZONE,
        "start": start_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end": end_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temporalGranularity": "hourly",
    }

    print("BATCH PIPELINE")
    print("Zone:", ZONE)
    print("Start:", params["start"])
    print("End:", params["end"])
    print("Granularity: Hourly")

    # --- ambil data mentah ---
    batch_results = {}
    for endpoint in BATCH_ENDPOINTS:
        print("\nMengambil:", endpoint)
        batch_results[endpoint] = get_electricity_data(endpoint, headers, params=params)

    raw_path = os.path.join(OUTPUT_DIR, "batch_raw.json")
    with open(raw_path, "w", encoding="utf-8") as f:
        json.dump(batch_results, f, indent=2)
    print("Raw batch JSON berhasil disimpan:", raw_path)

    # --- ubah ke dataframe ---
    mix_df = response_to_dataframe(batch_results["electricity-mix/past-range"])
    carbon_df = response_to_dataframe(batch_results["carbon-intensity/past-range"])
    renewable_df = response_to_dataframe(batch_results["renewable-energy/past-range"])
    load_df = response_to_dataframe(batch_results["total-load/past-range"])

    for df in (mix_df, carbon_df, renewable_df, load_df):
        if not df.empty and "zone" not in df.columns:
            df["zone"] = ZONE

    if any(df.empty for df in (mix_df, carbon_df, renewable_df, load_df)):
        raise RuntimeError(
            "Salah satu endpoint batch mengembalikan data kosong; cek log di atas."
        )

    mix_cols = [c for c in MIX_COLUMNS if c in mix_df.columns]
    mix_df = mix_df[mix_cols + ["zone"]]
    carbon_df = carbon_df[["datetime", "zone", "carbonIntensity"]]
    renewable_df = renewable_df[["datetime", "zone", "value"]].rename(
        columns={"value": "renewable_share_pct"}
    )
    load_df = load_df[["datetime", "zone", "value"]].rename(
        columns={"value": "total_load_mw"}
    )

    historical_clean = (
        mix_df.merge(carbon_df, on=["datetime", "zone"], how="outer")
        .merge(renewable_df, on=["datetime", "zone"], how="outer")
        .merge(load_df, on=["datetime", "zone"], how="outer")
        .sort_values("datetime")
        .reset_index(drop=True)
    )

    print(historical_clean.head(10).to_string())
    print("Jumlah baris:", len(historical_clean))
    print("Jumlah kolom:", len(historical_clean.columns))

    # --- data quality check ---
    print("\nBATCH DATA QUALITY CHECK")
    print("\nData Shape:", historical_clean.shape)
    print(
        "\nDuplicate Timestamp:",
        historical_clean.duplicated(subset=["datetime", "zone"]).sum(),
    )
    missing = historical_clean.isna().sum()
    print("\nMissing Values:")
    print(missing[missing > 0].to_string() if (missing > 0).any() else "(tidak ada)")

    # Tambahan dibanding notebook: simpan hasil batch agar bisa dipakai tahap berikutnya.
    clean_path = os.path.join(OUTPUT_DIR, "batch_clean.csv")
    historical_clean.to_csv(clean_path, index=False)
    print("Batch clean CSV berhasil disimpan:", clean_path)

    # --- Upload ke Silo (MinIO) Bronze ---
    try:
        import boto3
        from botocore.client import Config
        import io

        minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://100.80.138.64:9000")
        minio_key = os.getenv("MINIO_APP_ACCESS_KEY", "pipeline")
        minio_secret = os.getenv("MINIO_APP_SECRET_KEY", "change-me-min-8-chars")
        lake_bucket = os.getenv("LAKE_BUCKET", "lake")

        s3 = boto3.client(
            "s3",
            endpoint_url=minio_endpoint,
            aws_access_key_id=minio_key,
            aws_secret_access_key=minio_secret,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )

        now_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        try:
            buf = io.BytesIO()
            historical_clean.to_parquet(buf, index=False, engine="pyarrow")
            body_data = buf.getvalue()
            content_type = "application/octet-stream"
            s3_key = f"bronze/batch/source=electricity_maps/batch_{now_str}.parquet"
        except Exception:
            body_data = historical_clean.to_csv(index=False).encode("utf-8")
            content_type = "text/csv"
            s3_key = f"bronze/batch/source=electricity_maps/batch_{now_str}.csv"

        s3.put_object(
            Bucket=lake_bucket,
            Key=s3_key,
            Body=body_data,
            ContentType=content_type,
        )
        print(f"Data batch BERHASIL diunggah ke Silo: s3://{lake_bucket}/{s3_key}")
    except Exception as exc:
        print(f"Gagal mengunggah ke Silo (MinIO): {exc}")

    return historical_clean


# ---------------------------------------------------------------------------
# STREAMING (polling)
# ---------------------------------------------------------------------------
def get_latest_snapshot(endpoint, headers):
    result = get_electricity_data(endpoint, headers, params={"zone": ZONE})
    if result is None:
        return None

    df = response_to_dataframe(result)
    if df.empty:
        return None

    df["endpoint"] = endpoint
    df["ingest_time"] = datetime.now(timezone.utc).isoformat()
    if "zone" not in df.columns:
        df["zone"] = ZONE
    return df


def run_streaming(headers) -> pd.DataFrame:
    print("STREAMING CONFIGURATION")
    print("Polling interval:", POLLING_INTERVAL, "seconds")
    print("Polling interval:", POLLING_INTERVAL / 60, "minutes")
    print("Maximum cycles:", MAX_CYCLES)

    stream_records = []

    for cycle in range(1, MAX_CYCLES + 1):
        print("\n" + "=" * 60)
        print(f"STREAMING CYCLE {cycle}/{MAX_CYCLES}")
        print("Waktu:", datetime.now(timezone.utc).isoformat())

        for endpoint in STREAM_ENDPOINTS:
            print("\nMengambil:", endpoint)
            snapshot = get_latest_snapshot(endpoint, headers)

            if snapshot is not None:
                records = snapshot.to_dict(orient="records")
                stream_records.extend(records)
                print("Berhasil:", len(records), "record")
            else:
                print("Tidak ada data dari endpoint ini.")

        # Simpan di setiap siklus agar data tidak hilang jika proses terhenti.
        pd.DataFrame(stream_records).to_csv(
            os.path.join(OUTPUT_DIR, "streaming_snapshots.csv"), index=False
        )
        with open(
            os.path.join(OUTPUT_DIR, "streaming_snapshots.jsonl"), "w", encoding="utf-8"
        ) as f:
            for record in stream_records:
                f.write(json.dumps(record, default=str) + "\n")

        print("\nJumlah record terkumpul:", len(stream_records))

        if cycle < MAX_CYCLES:
            print(f"Menunggu {POLLING_INTERVAL} detik sebelum polling berikutnya...")
            time.sleep(POLLING_INTERVAL)

    print("\nSTREAMING SELESAI.")

    streaming_df = pd.DataFrame(stream_records)
    print(streaming_df.head(10).to_string())
    print("Total streaming records:", len(streaming_df))
    if not streaming_df.empty:
        print("\nRecord per endpoint:")
        print(streaming_df.groupby("endpoint").size().to_string())

    return streaming_df


from fastapi import FastAPI, Header, HTTPException, BackgroundTasks
import uvicorn

app = FastAPI(title="batch_ingest")


@app.get("/health")
def health():
    return {"status": "ok", "service": "batch_ingest"}


@app.post("/run")
def run_job(background_tasks: BackgroundTasks, x_token: str = Header(None)):
    expected_token = os.getenv("JOB_RUNNER_TOKEN")
    if expected_token and x_token != expected_token:
        raise HTTPException(status_code=401, detail="Invalid token")

    try:
        headers = get_headers()
        # Jalankan batch di background agar tidak timeout di HTTP Airflow
        background_tasks.add_task(run_batch, headers)
        return {"status": "running", "message": "Batch ingestion triggered"}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


# ---------------------------------------------------------------------------
def main() -> None:
    headers = get_headers()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    print("API berhasil dikonfigurasi.")
    print("Zone:", ZONE)

    validate_zone(headers)
    run_batch(headers)
    run_streaming(headers)


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8081"))
    uvicorn.run(app, host="0.0.0.0", port=port)
