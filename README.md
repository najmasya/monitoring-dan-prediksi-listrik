# Renewable Energy and Electricity Demand Intelligence

Platform data end-to-end (batch + streaming + Medallion + MLflow + FastAPI + Streamlit + Prometheus/Grafana/Alertmanager) untuk monitoring dan prediksi beban listrik serta bauran energi terbarukan di Indonesia.

**Topologi Aktif: Single-Node (`deploy/single-node/docker-compose.yml`)**  
Seluruh layanan berjalan terisolasi dalam container Docker pada **1 mesin/VM lokal** (Profil A: Compact) melalui internal Docker bridge network, dengan port host hanya di-bind ke `127.0.0.1`.  
Panduan menjalankan full stack: [deploy/single-node/README.md](deploy/single-node/README.md).

> **Catatan data & keamanan**
> - Target demand berasal dari estimasi Electricity Maps (`isEstimated=true`), bukan pengukuran beban aktual. Semua metrik akurasi dihitung terhadap target estimasi ini.
> - Trainer gagal start jika `JOB_RUNNER_TOKEN` kosong atau masih `change-me`. `make secrets` menghasilkan token acak.
> - `API_AUTH_ENABLED=true` mengaktifkan RBAC (`API_ADMIN_TOKEN`, `API_OPERATOR_TOKEN`, `API_VIEWER_TOKEN`) pada `serving-api` dan `inference-api`. Pastikan seluruh token/password di `.env` diisi nilai acak sebelum menjalankan stack.

---

## Arsitektur Single-Node (4 Domain Logis dalam 1 Host)

```mermaid
flowchart LR
    EM["Electricity Maps & Open-Meteo"] --> PROD["Producer & Batch Ingest"]
    PROD --> KAFKA["Kafka 3.8.0 (KRaft)"]
    KAFKA --> CONS["Stream Consumer (Dedup, Watermark, DLQ)"]
    CONS --> MINIO["MinIO Object Store (Bronze / Silver / Gold Parquet)"]
    PROD --> MINIO
    AF["Airflow Scheduler & DAGs (Medallion + DQ Gate)"] <--> MINIO
    AF --> PG["PostgreSQL 16 Serving (serving.*, stream.*, meta.*)"]
    MINIO --> TRAIN["Trainer + MLflow Registry"]
    TRAIN --> PG
    CONS --> INF["Inference API (POST /predict)"]
    TRAIN --> INF
    INF --> PG
    PG --> SRV["Serving API (Read-Only + RBAC)"]
    SRV --> DASH["Streamlit Dashboard"]
    PROM["Prometheus + Exporters"] --> GRAF["Grafana"]
    PROM --> AM["Alertmanager -> Telegram"]
```

| Domain Logis | Service Container | Peran Utama | Port Lokal (`127.0.0.1`) |
|---|---|---|---|
| **Ingest** | `kafka`, `kafka-init`, `producer`, `consumer`, `batch-ingest` | Streaming Kafka (3 partisi) + batch ingest historis | `9092`, `8081` |
| **Medallion & Orkestrasi** | `minio`, `minio-init`, `postgres-airflow`, `airflow-webserver`, `airflow-scheduler` | Object store Parquet (`bronze/silver/gold`), DQ gate, lineage | `9000`, `9001`, `8080` |
| **Train & ML Registry** | `postgres-mlflow`, `mlflow`, `trainer` | Training time-series (70/15/15) & promosi model champion | `5000`, `8082` |
| **Serve & UI** | `postgres-serving`, `inference-api`, `serving-api`, `dashboard` | Online inference (`POST /predict`), API read-only (RBAC), Streamlit | `5432`, `8000`, `8001`, `8501` |
| **Observability** | `prometheus`, `grafana`, `alertmanager`, `blackbox-exporter`, `kafka-exporter`, `postgres-*-exporter` | Metrik pipeline/infra, dashboard operasi, 3+ alert Telegram | `9090`, `3000`, `9093` |

---

## Cara Menjalankan (Single-Node)

1. Salin `.env.example` ke `.env` dan isi seluruh kredensial/token (termasuk `JOB_RUNNER_TOKEN` dan `API_*_TOKEN`).
2. Jalankan seluruh stack dari `deploy/single-node/`:
   ```bash
   docker compose --env-file ../../.env -f deploy/single-node/docker-compose.yml up -d --build
   ```
3. Lihat panduan operasional lengkap di [deploy/single-node/README.md](deploy/single-node/README.md).

---

## Dokumentasi & Struktur

- `docs/01-pembagian-kerja.md`: Pembagian domain logis (Ingest, Medallion, Train, Serve) & kontrak tim.
- `docs/04-event-contract.md` & `docs/05-reliability-test-report.md`: Kontrak event Kafka, watermark, dedup, DLQ.
- `docs/06-scheduler-and-backfill-guide.md`: Panduan scheduler Airflow & backfill idempotent.
- `docs/08-security-and-audit.md`: Access Matrix RBAC (`401`/`403`), audit log, isolasi port, threat checklist.
- `docs/09-architecture-decisions-and-resource-budget.md`: ADR-01 s.d. ADR-05 & tabel resource budget.
- `docs/10-backup-and-restore.md`: Prosedur & script backup/restore (`infra/scripts/backup-restore.ps1`).
- `docs/11-data-dictionary-and-governance.md`: Data dictionary Bronze/Silver/Gold/Serving, ownership, retensi.
- `docs/12-evidence-table-f01-f20.md`: Pemetaan requirement F-01 s.d. F-20.
- `docs/13-f19-profiling-and-benchmark.md`: Hasil live benchmark model, serving, stream, batch, resource, dan analisis trade-off.

*(Catatan: Konfigurasi multi-node opsional per laptop tersedia di `deploy/node-{a-ingest,b-medallion,c-train,d-serve}/docker-compose.yml` dan `docs/02-tailscale.md`.)*

`services/*` berisi implementasi lengkap pipeline (producer, consumer, batch_ingest, trainer, inference_api, serving_api, dashboard, mlflow) beserta endpoint `/health` dan `/metrics`.
