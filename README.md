# DABD EIA Pipeline

Pipeline data listrik Amerika (EIA) dengan penyimpanan terdistribusi, berjalan lokal via Docker Compose.

## Arsitektur singkat

| Lapisan | Komponen | Peran |
|---|---|---|
| Batch | Prefect + `services/ingestion` | EIA API → MinIO Bronze → Silver → Gold → PostgreSQL |
| Streaming | `stream_producer` → Redpanda → `consumer` | Replay event, dedup, DLQ |
| Data lake terdistribusi | MinIO 4 node + Nginx LB | Erasure coding EC 2+2 |
| Serving | PostgreSQL primary + replica | Streaming replication (replica read-only) |
| Aplikasi | FastAPI (baca dari replica), Streamlit | API read-only & dashboard |
| ML | scikit-learn + MLflow | Forecast demand 24 jam |
| Observability | Prometheus, Alertmanager, Grafana, log JSON | Monitoring & alert |

## Struktur

```
.
├── docker-compose.yml
├── .env.example / .gitignore / Makefile
├── infra/        # nginx, minio-init, postgres (init, replica), prometheus, alertmanager, grafana
├── libs/dabd_common/   # logging JSON, metrics, klien S3 & DB (dipakai semua service)
├── services/     # ingestion, stream_producer, consumer, api, dashboard, ml_forecast, mlflow
├── scripts/      # demo failover MinIO
├── tests/  data/  docs/
```

## Menjalankan

```bash
make setup          # salin .env.example -> .env, lalu EDIT nilai change_me_*
make config         # validasi compose
make up             # build & jalankan semua
make ps             # semua service harus (healthy)
make tools          # opsional: Redpanda Console
```

| Layanan | URL |
|---|---|
| MinIO Console | http://localhost:9001 |
| Prefect UI | http://localhost:4200 |
| MLflow | http://localhost:5000 |
| FastAPI docs | http://localhost:8000/docs |
| Streamlit | http://localhost:8501 |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Alertmanager | http://localhost:9093 |

Jalankan flow `eia-batch` dari Prefect UI (atau tunggu cron) agar data Gold terisi.

## Demo penyimpanan terdistribusi

```bash
make failover
```
1 node mati → baca & tulis OK. 2 node mati → baca OK, tulis gagal (quorum).

Cek replikasi PostgreSQL:
```bash
docker compose exec postgres-primary psql -U dabd -c "SELECT client_addr, state FROM pg_stat_replication;"
docker compose exec postgres-replica psql -U dabd -c "SELECT pg_is_in_recovery();"
```

## Catatan
- Network: `dabd-data` (data plane), `dabd-app` (API/dashboard), `dabd-monitor`.
- Semua port di-bind ke `127.0.0.1` secara default (`BIND_ADDR`).
- TODO: JWT + RBAC di FastAPI, kanal notifikasi Alertmanager, dashboard Grafana, unit test.
