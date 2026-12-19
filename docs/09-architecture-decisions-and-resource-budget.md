# Architecture Decision Records (ADR-01 s.d. ADR-05) & Resource Budget

Dokumen ini mencatat keputusan arsitektur utama (*Architecture Decision Records*) sesuai ketentuan bagian 3.2 dan 3.3 TBP, beserta estimasi anggaran sumber daya (*resource budget*) per layanan.

---

## 1. Architecture Decision Records (ADR)

### ADR-01: Pemilihan Broker, Mekanisme Ack, Partisi, dan Delivery Semantics
- **Status:** Accepted
- **Konteks:** Pipeline membutuhkan broker streaming yang berjalan stabil di lingkungan lokal (single-node maupun 4-node Tailscale) dengan dukungan replay, consumer group lag monitoring, dan dead-letter queue (DLQ).
- **Keputusan:** Menggunakan **Apache Kafka 3.8.0 (KRaft mode)** (`apache/kafka:3.8.0`) tanpa ZooKeeper, dengan konfigurasi topik (`infra/scripts/init_topics.py`):
  - Topik `demand`, `generation`, `fuel_generation`: **3 partisi**, `replication_factor=1`.
  - Topik `dlq`: **1 partisi**, `replication_factor=1`.
  - Partition key menggunakan `zone` / `city` agar urutan event per wilayah terjaga.
- **Mekanisme Ack & Delivery Semantics:**
  - **Producer (`services/producer/app/producer.py`):** `acks="all"`, `enable.idempotence=True`, `retries=5`, `retry.backoff.ms=300` untuk mencegah duplikasi akibat retry jaringan.
  - **Consumer (`services/consumer/app/consumer.py`):** *At-least-once* dari broker dikombinasikan dengan deduplikasi `event_id` (`dedup.py`) dan watermark lateness (`ALLOWED_LATENESS_MINUTES=180`), sehingga menghasilkan **effective exactly-once** pada layer Bronze/Serving. Event gagal/invalid diarahkan ke topik `dlq`.
- **Trade-off:** `replication_factor=1` dipilih karena keterbatasan kapasitas lab (single broker), sehingga tidak mengklaim *broker-level high availability* jika node broker mati total; namun offset consumer tetap persisten di volume Docker.

---

### ADR-02: Format File, Object Store, Table Format, Partition Key, dan Retensi
- **Status:** Accepted
- **Konteks:** Dibutuhkan penyimpanan Medallion (`bronze`, `silver`, `gold`) yang hemat resource namun tetap mendukung transaksi/upsert konsisten untuk layer serving.
- **Keputusan:**
  - **Object Store:** S3-compatible object storage (**MinIO / `pgsty/silo`**) dengan bucket terpisah `lake`, `mlflow-artifacts`, `dq-reports`, dan `quarantine`.
  - **Format File & Table Format:** **Apache Parquet** (via PyArrow & DuckDB) untuk layer Silver/Gold di object store, dikombinasikan dengan **PostgreSQL 16 (`postgres:16-alpine`)** sebagai layer serving ACID (pengganti table format Lakehouse seperti Iceberg/Delta/Hudi sesuai ketentuan F-07).
  - **Partition Key:** Hive-style partitioning berdasarkan `date=YYYY-MM-DD` (dan `zone=` / `city=` pada stream Bronze) untuk mempercepat pruning saat query dan backfill.
  - **Retensi:**
    - `bronze/` (raw JSON/JSONL & replay): 90 hari.
    - `silver/` & `gold/` (Parquet terkurasi): 365 hari.
    - `quarantine/` & `dq-reports/`: 90 hari.
    - `postgres-serving` (`stream.fact_prediction`, `serving.*`): retensi aktif 365 hari dengan upsert berbasis `PRIMARY KEY`.
- **Trade-off:** Tidak memakai Iceberg/Delta/Spark untuk menghindari overhead JVM & memori tinggi pada profil lab 1–4 node; keterbatasan ini dikompensasi dengan ACID upsert (`ON CONFLICT DO UPDATE`) di PostgreSQL dan pencatatan run/lineage di `meta.lineage`.

---

### ADR-03: Pemilihan Batch/Stream Processor dan Batas Sumber Daya
- **Status:** Accepted
- **Konteks:** Pipeline harus memproses data historis/periodik (batch) dan data real-time (stream) dengan keterbatasan RAM/CPU laptop/VM lokal.
- **Keputusan:**
  - **Batch Processor & Orkestrator:** **Apache Airflow + Python (DuckDB, PyArrow, Pandas)** untuk menjalankan 5+ DAG (`dag_batch_ingestion`, `medallion_pipeline`, `stream_to_silver`, `periodic_forecast_pipeline`, `weather_demand_*`) dengan dukungan retry, backfill (`infra/scripts/run-backfill.py`), dan quality gate (`DQ_FAIL_THRESHOLD=0.95`).
  - **Stream Processor:** **Python `confluent-kafka` Consumer & Producer** (tanpa cluster Flink/Spark Streaming).
- **Batas Sumber Daya yang Diketahui:**
  - DuckDB & PyArrow memproses data secara in-process/columnar, sehingga sangat efisien untuk dataset skala ribuan–jutaan baris per hari, namun tidak cocok untuk skala multi-terabyte dalam satu VM tanpa partisi waktu.
  - Airflow LocalExecutor/Sequential dibatasi jumlah worker paralelnya agar tidak memicu *OOM (Out of Memory)* saat training dan transformasi berjalan bersamaan.

---

### ADR-04: Metode Inference ML, Karakteristik Data, Keamanan Endpoint, dan Model Baseline
- **Status:** Accepted
- **Konteks:** Sistem perlu menghasilkan prediksi beban listrik (`total_load_mw`) secara real-time saat event masuk sekaligus prediksi periodik (harian/mingguan).
- **Keputusan:**
  - **Metode Inference:** Hybrid — **Online API Inference** (`services/inference_api`, `POST /predict`) dipanggil real-time oleh Kafka consumer dan menyimpan hasil ke `stream.fact_prediction`, ditambah **Scheduled Batch Forecast** (`periodic_forecast_pipeline`) untuk horizon harian dan mingguan.
  - **Karakteristik Data:** Time-series beban listrik (`Electricity Maps`, catatan: menggunakan estimasi `isEstimated=true`) digabung dengan telemetri cuaca (`Open-Meteo` 4 kota: Jakarta, Surabaya, Medan, Makassar). Split kronologis `70% train / 15% val / 15% test` (`TRAIN_SEED=42`) mencegah *data leakage*.
  - **Baseline & Model Kandidat:** Baseline menggunakan **Seasonal Naive** (`seasonal_naive_predict`), dibandingkan secara terukur di **MLflow** terhadap `RandomForestRegressor`, `GradientBoostingRegressor`, dan **Champion `HistGradientBoostingRegressor`** (`champion_hourly_histgb`).
  - **Keamanan Endpoint:** Dilindungi RBAC Bearer/X-API-Key (`API_ADMIN_TOKEN`, `API_OPERATOR_TOKEN`, `API_VIEWER_TOKEN` — F-16), validasi numerik (`math.isfinite` & non-negatif -> `422`), pembatasan port ke `127.0.0.1` / Tailscale IP, dan audit log JSON terstruktur.

---

### ADR-05: Rencana Recovery, Backup, dan Klasifikasi Failure
- **Status:** Accepted
- **Konteks:** Platform harus dapat dipulihkan jika terjadi restart container, korupsi konfigurasi, atau kegagalan komponen stateful.
- **State yang Dipertahankan:**
  1. **PostgreSQL (`postgres-serving`, `postgres-airflow`, `postgres-mlflow`)**: tabel serving, lineage, metadata DAG, dan experiment MLflow.
  2. **Object Store (`minio` / `silo`)**: bucket `lake` (Bronze/Silver/Gold), `mlflow-artifacts`, `dq-reports`, `quarantine`.
  3. **Kafka**: offset consumer group (`grid-consumer`) dan topik `dlq`.
  4. **Konfigurasi**: file `.env` dan manifest Docker Compose.
- **Rencana Backup & Restore:** Backup berkala menggunakan `pg_dump` untuk ketiga database Postgres dan mirror/snapshot bucket MinIO, disertai verifikasi checksum SHA-256 sebelum dan sesudah restore (`scripts/backup_restore.ps1` / `docs/10-backup-and-restore.md`).
- **Failure yang Dapat Ditoleransi:**
  - Restart/crash `consumer`, `producer`, `inference-api`, `serving-api`, atau `dashboard`: **dapat ditoleransi** (Docker `restart`, Kafka menyimpan offset, consumer memproses backlog/pending messages saat hidup kembali).
  - Data invalid/terlambat > `ALLOWED_LATENESS_MINUTES`: **dapat ditoleransi** (dipisahkan ke `dlq` / `quarantine`).
- **Failure yang Tidak Dapat Ditoleransi (Single-Node):**
  - Kerusakan disk host tanpa backup eksternal atau matinya broker Kafka tunggal (`replication_factor=1`) sebelum pesan ter-flush ke disk.

---

## 2. Resource Budget per Layanan

Estimasi kapasitas profil **Compact / Single-Node** (target host: 8 vCPU, 16 GB RAM, 120 GB SSD):

| Layanan / Container | Peran | Est. CPU | Est. RAM | Est. Disk (Awal) | Estimasi Pertumbuhan / Bulan |
|---|---|---|---|---|---|
| `kafka` + `kafka-exporter` | Message broker & metrik | 0.50 – 1.00 vCPU | 768 MB – 1.2 GB | 1.0 GB | +1.5 GB (retensi log 7 hari) |
| `minio` (`silo`) | Object store Medallion & MLflow | 0.50 vCPU | 512 MB | 1.0 GB | +2.0 – 5.0 GB (Parquet + artefak) |
| `airflow-webserver` + `scheduler` | Orkestrasi DAG & transformasi | 1.00 – 1.50 vCPU | 1.5 – 2.0 GB | 1.0 GB | +500 MB (task logs) |
| `postgres-airflow` | Metadata Airflow | 0.25 vCPU | 256 MB | 300 MB | +100 MB |
| `postgres-serving` | Gold marts, `fact_prediction`, `meta` | 0.50 vCPU | 512 MB | 500 MB | +300 – 800 MB |
| `postgres-mlflow` + `mlflow` | Tracking & Model Registry | 0.50 vCPU | 512 MB | 500 MB | +200 MB |
| `trainer` | Training ML periodik | 1.00 – 2.00 vCPU (burst) | 1.0 – 1.5 GB (burst) | 500 MB | +200 MB (model cache) |
| `producer` + `consumer` + `batch-ingest` | Ingest stream & batch | 0.75 vCPU | 512 MB total | 200 MB | +100 MB (cache lokal) |
| `inference-api` + `serving-api` + `dashboard` | Serving API, ML API, Streamlit UI | 1.00 vCPU | 768 MB total | 200 MB | Minimal (<50 MB) |
| `prometheus` + `grafana` + `alertmanager` + exporters | Observability & Alerting | 0.75 vCPU | 768 MB total | 1.0 GB | +1.0 – 2.0 GB (TSDB metrics) |
| **Total Estimasi (Steady State)** | **Seluruh Platform** | **~5.5 – 7.5 vCPU** | **~7.0 – 8.5 GB** | **~6.2 GB** | **~6 – 11 GB / bulan** |
