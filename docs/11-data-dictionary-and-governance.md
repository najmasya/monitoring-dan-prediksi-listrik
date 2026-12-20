# Data Dictionary, Metadata, Ownership & Governance (F-06 & F-09)

Dokumen ini melengkapi katalog metadata (`meta.catalog`, `meta.lineage`) dan kontrak skema JSON (`schemas/*.json`) dengan definisi **Data Dictionary** per layer Medallion, *ownership*, klasifikasi data, jadwal refresh, dan kebijakan retensi.

---

## 1. Ownership, Klasifikasi & Retensi per Layer

| Layer | Lokasi | Format | Owner | Klasifikasi | Jadwal Refresh | Retensi |
|---|---|---|---|---|---|---|
| **Bronze (Raw)** | `s3://lake/bronze/` (`electricity_maps/`, `stream/`) | JSON / JSONL | Tim Ingest (Node A) | Internal / Public Open Data | Real-time (stream) & Terjadwal (batch) | 90 hari |
| **Silver (Validated)** | `s3://lake/silver/` | Apache Parquet | Tim Medallion (Node B) | Internal / Curated | Periodik via Airflow DAG | 365 hari |
| **Gold (Curated)** | `s3://lake/gold/marts/` | Apache Parquet | Tim Medallion (Node B) | Internal / Analytical | Periodik via Airflow DAG | 365 hari |
| **Serving & Stream DB** | `postgres-serving` (`serving.*`, `stream.*`, `meta.*`) | PostgreSQL 16 ACID | Tim Serve (Node D) | Internal / Serving | Real-time + Upsert DAG | 365 hari |
| **Quarantine & DQ** | `s3://quarantine/`, `s3://dq-reports/`, Kafka `dlq` | JSON / JSONL | Tim Medallion & Ingest | Internal / Audit | Saat terjadi error / DQ fail | 90 hari |

---

## 2. Data Dictionary — Layer Bronze (Stream & Batch)

Kontrak skema envelope (`schemas/envelope.json`):
- `event_id` (`string`, PK/dedup key): format `{topic}:{zone}:{event_time_utc}`
- `event_time` (`string`, ISO 8601 UTC): waktu kejadian sebenarnya (dipisahkan dari `processing_time`)
- `ingest_time` (`string`, ISO 8601 UTC): waktu event diterima producer/batch-ingest
- `payload_version` (`string`): versi kontrak payload (mis. `1.0`)
- `source` (`string`): sumber data (`electricity_maps` / `open_meteo`)
- `data` (`object`): payload spesifik topik (`schemas/demand.json`, `schemas/generation.json`, `schemas/fuel_generation.json`)

Batch ingestion (`services/batch_ingest`) menambahkan metadata `batch_id`, `source`, `ingest_time`, serta `checksum` / `row_count`.

---

## 3. Data Dictionary — Layer Silver & Gold (MinIO Parquet)

| Dataset | Lokasi (`s3://lake/...`) | Grain | Business / Partition Key | Deskripsi |
|---|---|---|---|---|
| `demand` (Silver) | `silver/demand/date=YYYY-MM-DD/` | 1 jam per zona (`ba`, `ts_utc`) | `(ba, ts_utc)` | Hasil normalisasi demand, dedup, dan validasi tipe/range |
| `generation` (Silver) | `silver/generation/date=YYYY-MM-DD/` | 1 jam per zona & jenis pembangkit | `(ba, ts_utc, fuel_type)` | Produksi energi per sumber & flag `is_renewable` |
| `weather_demand` (Silver) | `silver/weather_demand_combined/` | 1 jam per zona | `(ba, ts_utc)` | Gabungan fitur cuaca tertimbang 13 kota + demand |
| `demand_hourly` (Gold) | `gold/marts/demand_hourly.parquet` | 1 jam per zona | `(ba, ts_utc)` | Mart beban listrik terkurasi |
| `generation_mix` (Gold) | `gold/marts/generation_mix.parquet` | 1 jam per zona & `fuel_type` | `(ba, ts_utc, fuel_type)` | Mart bauran energi terbarukan vs fosil |
| `demand_forecast_hourly/daily/weekly` | `gold/marts/demand_forecast_*.parquet` | Jam / Hari / Minggu (WIB) | `(horizon, ba, period_start_wib)` | Output prediksi batch/ML untuk serving |

---

## 4. Data Dictionary — PostgreSQL Serving (`infra/postgres/serving/`)

### 4.1 `serving.demand_hourly`
- **Grain:** 1 jam per Balancing Authority (`ba`, `ts_utc`).
- **Kolom:** `ba` (`TEXT`, PK), `ts_utc` (`TIMESTAMPTZ`, PK), `demand_mwh` (`DOUBLE PRECISION`), `live_observed_at` (`TIMESTAMPTZ`, penanda observasi live dengan trigger `preserve_live_demand`).

### 4.2 `serving.generation_mix`
- **Grain:** 1 jam per zona & tipe bahan bakar (`ba`, `ts_utc`, `fuel_type`).
- **Kolom:** `ba` (`TEXT`, PK), `ts_utc` (`TIMESTAMPTZ`, PK), `fuel_type` (`TEXT`, PK), `generation_mwh` (`DOUBLE PRECISION`), `is_renewable` (`BOOLEAN`).

### 4.3 `serving.forecast_accuracy`
- **Grain:** 1 jam per zona & versi model (`ba`, `ts_utc`, `model_version`).
- **Kolom:** `ba` (`TEXT`, PK), `ts_utc` (`TIMESTAMPTZ`, PK), `model_version` (`TEXT`, PK), `actual` (`DOUBLE PRECISION`), `predicted` (`DOUBLE PRECISION`), `abs_error` (`DOUBLE PRECISION`).

### 4.4 `serving.demand_forecast_periodic`
- **Grain:** 1 periode (`daily` / `weekly`) per zona (`horizon`, `ba`, `period_start_wib`).
- **Kolom:** `horizon` (`TEXT`, `'daily'|'weekly'`), `ba` (`TEXT`), `period_start_wib` (`TIMESTAMPTZ`), `period_end_wib` (`TIMESTAMPTZ`), `predicted_average_mw` (`DOUBLE PRECISION >= 0`), `predicted_total_mwh` (`DOUBLE PRECISION >= 0`), `predicted_peak_mw` (`DOUBLE PRECISION >= avg`), `avg_model_name`, `avg_model_version`, `peak_model_name`, `peak_model_version`, `generated_at`, `status`.

### 4.5 `stream.fact_prediction`
- **Grain:** 1 prediksi per input event & versi model (`input_record_id`, `model_version`).
- **Kolom:** `input_record_id` (`TEXT`, PK), `model_version` (`TEXT`, PK), `predicted_at` (`TIMESTAMPTZ`), `updated_at` (`TIMESTAMPTZ`), `event_ts` (`TIMESTAMPTZ`), `target_ts` (`TIMESTAMPTZ`), `input_value` (`DOUBLE PRECISION`), `value` (`DOUBLE PRECISION`), `latency_ms` (`DOUBLE PRECISION`), `status` (`'ok'|'error'|'fallback'`), `error_message` (`TEXT`).

### 4.6 `stream.weather_national` & `stream.weather_city`
- `stream.weather_national`: PK `event_id` (`TEXT`), `observed_at`, `zone`, agregat cuaca nasional (`avg_temperature`, `avg_humidity`, `national_weather_factor`, `solar_potential`, `wind_potential`, `cities_ok`, `cities_total`).
- `stream.weather_city`: PK `(location, observed_at)`, metrik cuaca per kota (`temperature_2m`, `relative_humidity_2m`, `shortwave_radiation`, `cloud_cover`, `wind_speed_10m`, `precipitation`, `national_weight`).

### 4.7 `meta.catalog` & `meta.lineage`
- `meta.catalog`: `table_name` (`TEXT`, PK), `description` (`TEXT`), `owner` (`TEXT`), `updated_at` (`TIMESTAMPTZ`).
- `meta.lineage`: `id` (`BIGSERIAL`, PK), `source` (`TEXT`), `target` (`TEXT`), `dag_id` (`TEXT`), `run_id` (`TEXT`), `row_count` (`BIGINT`), `dq_pass` (`BOOLEAN`), `published_at` (`TIMESTAMPTZ`).

---

## 5. End-to-End Lineage Path
`Electricity Maps / Open-Meteo` -> `Kafka (demand, generation, fuel_generation, weather.)` / `batch_ingest` -> `MinIO Bronze (s3://lake/bronze/)` -> `Airflow Silver DAGs (s3://lake/silver/)` + `DQ Gate (s3://dq-reports/)` -> `Airflow Gold DAGs (s3://lake/gold/marts/)` -> `postgres_writer.py (meta.lineage)` -> `Postgres Serving (serving.*, stream.*)` -> `Serving API / Streamlit Dashboard & MLflow Trainer`.
