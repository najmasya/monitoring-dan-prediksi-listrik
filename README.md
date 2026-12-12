# Renewable Energy and Electricity Demand Intelligence

Pipeline stream + batch (Kafka, MinIO medallion, Airflow, MLflow, FastAPI, Streamlit) yang bisa dijalankan di satu laptop atau empat laptop melalui Tailscale.

**Satu laptop:** ikuti [langkah menjalankan full stack](deploy/single-node/README.md), dari konfigurasi `.env`, training model per jam, hingga prediksi live dan dashboard. Bagian di bawah ini khusus deployment empat laptop.

> **Catatan data & keamanan**
> - Target demand berasal dari estimasi Electricity Maps (`isEstimated=true`), bukan pengukuran beban aktual. Semua metrik akurasi dihitung terhadap target estimasi ini.
> - Trainer gagal start jika `JOB_RUNNER_TOKEN` kosong atau masih `change-me`. `make secrets` menghasilkan token acak.
> - Known limitation: `services/producer` dan `services/batch_ingest` masih memiliki default `JOB_RUNNER_TOKEN=change-me`; beberapa service lain juga punya default password serupa. Wajib diisi lewat `.env`.

## Pembagian laptop

| Node | Laptop | Peran | Service (Docker) | Port (di IP Tailscale) |
|---|---|---|---|---|
| A | 1 | Stream + Batch ingest | kafka, kafka-init, producer, consumer, batch-ingest | 8081 |
| B | 2 | Medallion + Orkestrasi + DQ | minio, minio-init, postgres (Airflow), airflow-webserver/scheduler | 9000, 9001, 8080 |
| C | 3 | Train | postgres-mlflow, mlflow, trainer | 5000, 8082 |
| D | 4 | Serve | postgres-serving, inference-api, serving-api, dashboard | 5432, 8000, 8001, 8501 |

Detail tanggung jawab per laptop: `docs/01-pembagian-kerja.md`. Setup Tailscale: `docs/02-tailscale.md`.

## Alur lintas laptop

| Dari -> Ke | Port | Tujuan |
|---|---|---|
| A -> B | 9000 | consumer & batch-ingest tulis Bronze ke MinIO |
| A -> D | 8000 | consumer memanggil `POST /predict` |
| B -> A | 8081 | Airflow memicu batch ingest |
| B -> C | 8082, 5000 | Airflow memicu training / batch inference; cek registry |
| B -> D | 5432 | Airflow publish gold marts ke Postgres serving |
| C -> B | 9000 | trainer baca Gold, MLflow simpan artefak |
| D -> C | 5000 | inference-api memuat model alias `champion` |

## Urutan menyalakan (pertama kali)

1. Semua laptop: install Docker + Tailscale, `tailscale up`, catat `tailscale ip -4`.
2. Semua laptop: `git clone`, `cp .env.example .env`, isi IP node + secret (`make secrets`).
   File `.env` harus **identik** di semua laptop.
3. Urutan: **B -> C -> D -> A**
   ```bash
   make up NODE=b    # laptop 2
   make up NODE=c    # laptop 3
   make up NODE=d    # laptop 4
   make up NODE=a    # laptop 1
   ```
4. Cek koneksi: `make check-net NODE=<a|b|c|d>` dan jalankan DAG `smoke_connectivity` di Airflow.

## Perintah

`make config|up|down|logs|ps|check-net NODE=<a|b|c|d>`

## Struktur

```
deploy/node-{a-ingest,b-medallion,c-train,d-serve}/docker-compose.yml
services/   producer consumer batch_ingest trainer inference_api serving_api dashboard mlflow
airflow/    Dockerfile requirements.txt dags/ plugins/
infra/      minio/ postgres/serving/ tailscale/acl.hujson scripts/
docs/ tests/
```

`services/*` saat ini **stub** (hanya `/health` / heartbeat) agar seluruh stack dapat dinyalakan dan
health check lulus. Ganti isi `app/main.py` dengan implementasi asli tanpa mengubah kontrak health.
