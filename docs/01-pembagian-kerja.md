# Pembagian Kerja & Domain Logis Arsitektur

Pada implementasi aktif (**Single-Node**, `deploy/single-node/docker-compose.yml`), seluruh layanan dijalankan bersama dalam satu host/VM Docker, namun tetap dibagi menjadi **4 domain logis** (Ingest, Medallion, Train, Serve) agar batas tanggung jawab dan kontrak antar komponen tetap terisolasi. *(Label Node A–D di bawah juga dapat dipetakan ke 4 laptop terpisah jika menggunakan mode opsional `deploy/node-*`.)*

## Domain Ingest (Logical Node A): Stream + Batch Ingest
- Producer (Python): ambil Electricity Maps hourly latest / replay window -> Kafka `demand`, `generation`, `fuel_generation`.
- Consumer: validasi skema, dedup `event_id`, watermark/allowed lateness, flag late (**F-04, F-05**).
  Event valid -> `POST /predict` ke Inference API (Node D) dan -> Bronze (MinIO, Node B).
  Event invalid/too-late -> `dlq`.
- Batch ingest (Python): Electricity Maps historical (demand, fuel-generation, carbon-intensity),
  metadata `batch_id, source, ingest_time, checksum, row count`, idempotent + retry (**F-02**).
  Dipicu Airflow lewat HTTP (`POST /run`, header `X-Token`).
- Beban: ringan-sedang. Harus menyala saat demo stream.
- Deliverable: topic Kafka, DLQ, unit test validasi, bukti idempotensi (jalankan ingest 2x = hasil sama).

## Domain Medallion (Logical Node B): Medallion + Orkestrasi + Quality Gate
- MinIO: bucket `lake` (prefix bronze/silver/gold), `mlflow-artifacts`, `dq-reports`, `quarantine`.
- Transform Bronze -> Silver (UTC/DST, unit, dedup business key, split quarantine) -> Gold
  (`demand_hourly`, `generation_mix`, `forecast_accuracy` + features).
- Quality Gate (Soda/GE): not-null, range, unique, cross-check; blokir publish di bawah threshold (**F-08**);
  tulis DQ report JSON; alert Telegram.
- Airflow DAG: ingest, transform, DQ, marts, train | schedule, manual trigger, retry, backfill(start,end),
  failure callback (**F-02, F-03**). Publish Gold -> Postgres serving (Node D) hanya jika DQ lulus.
- Beban: disk & RAM terbesar (data lake). Spesifikasi storage terbesar di sini.
- Deliverable: 5 DAG, DQ report, bukti backfill, lineage ke `meta.lineage`.

## Domain Train (Logical Node C): Train & Model Registry
- Feature + training (scikit-learn): RandomForest, HistGradientBoosting, GradientBoosting; split kronologis
  70/15/15, fixed seed (**F-11**). Khusus weekly: rolling-origin 4 fold × 16 minggu pada seluruh pre-test
  (85%), model final di-refit pada pre-test dan diuji sekali pada 15% test holdout; jumlah fold otomatis
  dikurangi jika data pendek.
- MLflow: tracking + registry; log dataset version, git commit; alias per horizon
  (`champion_hourly`, `champion_daily`, `champion_weekly`) dengan seleksi otomatis berbasis `val_mae`;
  `test_mae` hanya dilaporkan, sedangkan guardrail yang tersisa adalah persistence baseline, minimum
  improvement, dan ukuran model.
- Perbandingan champion weekly memakai fold yang seluruhnya setelah `train_end` champion; jika tidak ada,
  dipakai seluruh fold dengan flag `champion_val_overlap_risk=true`.
- Promosi fail-closed: jika champion gagal dimuat, training dihentikan. Kandidat gagal dicatat sebagai
  run `failed` dan tidak diikutkan seleksi.
- Target training adalah estimasi Electricity Maps (`isEstimated=true`), bukan beban aktual; provenance
  ditandai di MLflow run/model version.
- Batch inference + evaluasi (actual vs predicted) -> mart `forecast_accuracy`.
- Dipicu Airflow via `trainer` (`POST /train`, `POST /batch-inference`).
- Beban: CPU tinggi saat training. Laptop dengan CPU terbaik.
- Deliverable: eksperimen MLflow, model champion, laporan akurasi vs baseline (terhadap target estimasi).

## Domain Serve (Logical Node D): Serve & Dashboard
- Postgres serving: `stream.fact_prediction`, gold marts, catalog & lineage.
  Role `app_writer` (tulis) dan `serving_ro` (read-only).
- Inference API (FastAPI): muat `champion` dari MLflow, `POST /predict`, tulis `fact_prediction`.
- Serving API read-only: 3+ endpoint, 10 query, OpenAPI, 4xx pada tanggal invalid (**F-10**).
- Dashboard Streamlit: 4+ KPI, 2 filter, freshness, forecast (**F-13**).
- Beban: ringan, tetapi harus paling stabil/always-on saat demo.
- Deliverable: OpenAPI, dashboard, test endpoint 4xx.

## Kontrak antar tim (sepakati lebih dulu)
- Skema event Kafka + nama kolom Bronze/Silver/Gold.
- Skema `fact_prediction` dan request/response `POST /predict`.
- Nama model MLflow (`demand_hourly_forecaster`, `demand_daily_forecaster`, `demand_weekly_forecaster`)
  + alias `champion_hourly`, `champion_daily`, `champion_weekly`.
- Format request job runner: `POST /run` dan `POST /train` dengan header `X-Token: $JOB_RUNNER_TOKEN`.
