# Panduan Integrasi Penjadwalan & Backfill (Node A - Ingestion)

**Dokumen Versi:** 1.0  
**Tugas Roadmap:** Task 8 - Scheduler dan Backfill  
**Role:** Laptop 1 (Node A) - Batch Ingest & Scheduling Integration

---

## 1. Arsitektur Penjadwalan & Orkestrasi Terdistribusi

Sistem pemantauan dan prediksi listrik menggunakan integrasi penjadwalan terdistribusi antara **Node B (Laptop 2: Apache Airflow)** dan **Node A (Laptop 1: Batch Ingest Service)** melalui jaringan Tailscale:

```mermaid
sequenceDiagram
    autonumber
    participant Airflow as Node B (Airflow Scheduler)
    participant NodeA as Node A (Batch Ingest :8081)
    participant Bronze as Bronze Lake (MinIO Node B / Local)

    Note over Airflow,NodeA: Trigger Periodik Harian (@daily)
    Airflow->>NodeA: GET /health (Pre-flight check)
    NodeA-->>Airflow: 200 OK {"status": "ok"}
    
    Airflow->>NodeA: POST /run (Header X-Token: $JOB_RUNNER_TOKEN)<br/>{"dataset": "all", "start_date": "...", "end_date": "..."}
    Note over NodeA: Fetch batch data & calculate SHA-256
    NodeA->>Bronze: Upload data.json + manifest.json (3x retry backoff)
    NodeA-->>Airflow: 200 OK {"status": "success", "batch_id": "...", "checksum_sha256": "..."}
    Airflow->>Airflow: Verifikasi manifest & baris > 0
```

---

## 2. Airflow DAG Resmi: `dag_batch_ingestion`

File DAG: [`airflow/dags/dag_batch_ingestion.py`](file:///c:/Users/yoeke/Documents/Sains%20Data%205/Desain%20Aplikasi%20%26%20Big%20Data/project/monitoring-dan-prediksi-listrik/airflow/dags/dag_batch_ingestion.py)

### Spesifikasi DAG:
- **DAG ID:** `dag_batch_ingestion`
- **Jadwal Eksekusi:** `@daily` (Pukul 00:00 UTC setiap hari).
- **Target URL:** `http://${NODE_A_TS_IP}:8081/run`
- **Header Keamanan:** `X-Token: $JOB_RUNNER_TOKEN`
- **Strategi Retry Kegagalan Sementara:**
  - `retries`: 3 kali percobaan.
  - `retry_delay`: 2 menit.
  - `retry_exponential_backoff`: True (faktor 2.0).
  - `max_retry_delay`: 10 menit.

---

## 3. Mekanisme Backfill Historis Berdasarkan Rentang Tanggal

Untuk memuat atau mengisi kembali (*backfill*) data historis rentang tanggal yang luas tanpa membebani memori, disediakan **Date-Range Chunking Engine** ([services/batch_ingest/app/backfill.py](file:///c:/Users/yoeke/Documents/Sains%20Data%205/Desain%20Aplikasi%20%26%20Big%20Data/project/monitoring-dan-prediksi-listrik/services/batch_ingest/app/backfill.py)).

### Pemanggilan via HTTP Endpoint:
```bash
curl -X POST "http://localhost:8081/backfill" \
  -H "X-Token: dev-secret-token-123456" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset": "all",
    "start_date": "2024-01-01T00:00:00Z",
    "end_date": "2024-01-31T23:59:59Z",
    "chunk_days": 7
  }'
```

### Eksekusi Mandiri via Script CLI Operator:
Tersedia tool CLI di [`infra/scripts/run-backfill.py`](file:///c:/Users/yoeke/Documents/Sains%20Data%205/Desain%20Aplikasi%20%26%20Big%20Data/project/monitoring-dan-prediksi-listrik/infra/scripts/run-backfill.py):
```bash
# Menjalankan backfill 1 bulan dengan ukuran chunk 7 hari
python infra/scripts/run-backfill.py --start 2024-01-01 --end 2024-01-31 --chunk-days 7

# Mode in-process langsung (tanpa melalui web server HTTP)
python infra/scripts/run-backfill.py --start 2024-01-01 --end 2024-01-14 --chunk-days 7 --in-process
```

---

## 4. Jaminan Rerun & Idempotensi (Mathematical Proof)

Ketika sebuah eksekusi batch atau backfill dijalankan ulang (*rerun*) untuk interval waktu yang sama:
1. **Determinisme Checksum:** Checksum SHA-256 dari `data.json` dijamin 100% identik dengan hasil sebelumnya.
2. **Atomic Overwrite:** Partisi `run=<batch_id>` ditimpa secara atomik tanpa menyebabkan duplikasi baris atau penumpukan data ganda.
3. Teruji secara otomatis di unit test [`tests/test_scheduler_and_backfill.py::test_rerun_idempotency_proof`](file:///c:/Users/yoeke/Documents/Sains%20Data%205/Desain%20Aplikasi%20%26%20Big%20Data/project/monitoring-dan-prediksi-listrik/tests/test_scheduler_and_backfill.py).

---

## 5. Standalone Scheduler Daemon (Laptop 1)

Untuk keperluan demo atau pengujian lokal saat Airflow Node B belum aktif, Laptop 1 dapat mengaktifkan scheduler mandiri berbasis timer:

```bash
# Jalankan batch ingestion otomatis tiap 60 menit
python -m services.batch_ingest.app.main --schedule --interval-minutes 60

# Atau menggunakan modul scheduler langsung
python -m services.batch_ingest.app.scheduler --interval-minutes 60 --dataset all
```
