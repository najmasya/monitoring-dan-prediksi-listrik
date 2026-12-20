# Laporan Keandalan Ingestion (Reliability Ingestion Report) - Node A

**Dokumen Versi:** 1.0  
**Tanggal Pengujian:** 16 November 2026  
**Peran Sistem:** Laptop 1 (Node A) - Stream & Batch Ingestion  
**Status Pengujian:** **ALL PASS (44 passed in 11.22s)**

---

## 1. Ringkasan Eksekutif

Pada pengujian **Task 7: Reliability Ingestion**, serangkaian mekanisme ketahanan sistem (*fault-tolerance*) telah diimplementasikan dan diverifikasi untuk memastikan streaming pipeline tahan terhadap gangguan jaringan, pesan duplikat, poison pill (data rusak), keterlambatan event (*event lateness*), serta restart tak terduga (*consumer crash/restart*) tanpa ada data yang hilang maupun terproses ganda.

---

## 2. Arsitektur & Komponen Keandalan yang Diterapkan

```mermaid
flowchart TD
    K[Kafka Broker / Topic] --> C[Consumer Poll]
    C --> V{1. Validasi Schema & Deserialisasi}
    V -- Corrupt JSON / Schema Mismatch --> DLQ[Dead Letter Queue topic: dlq]
    V -- Valid --> D{2. Deduplikasi Awal event_id}
    D -- Duplicate Detected --> ACK1[Commit Offset & Skip Storage/Inference]
    D -- Unique Event --> W{3. Watermark & Lateness Check}
    W -- Lateness > 180 min --> DLQ
    W -- Toleransi Waktu OK --> S[4. Simpan ke Bronze Lake]
    S --> I[5. Forward ke Inference API Node D dengan Retry]
    I --> ACK2[6. Manual Offset Commit at-least-once]
```

### Komponen Utama:

1. **Deduplikasi Awal (`services/consumer/app/dedup.py`):**
   - Menggunakan sliding window LRU cache (`OrderedDict`) berkapasitas 10.000 `event_id` aktif.
   - Dilakukan tepat setelah validasi skema dasar sebelum memicu I/O berat. Jika `event_id` sudah pernah diproses, offset langsung di-commit dan payload dilewati tanpa penulisan ganda ke Bronze lake.
2. **Retry dengan Exponential Backoff & Jitter (`services/consumer/app/retry.py`):**
   - Diterapkan pada pemanggilan HTTP ke **Node D Inference API** (`POST /predict`) dan **MinIO S3**.
   - Parameter: `max_retries=3`, `base_delay=0.2s`, `backoff_factor=2.0`, dan random jitter (10-100ms).
   - Menjamin lonjakan beban sesaat atau kedipan koneksi Tailscale tidak menyebabkan event dibuang.
3. **Watermark Tracker & Allowed Lateness (`services/consumer/app/watermark.py`):**
   - Melacak watermark waktu observasi data tertinggi yang masuk (`current_watermark`).
   - Batas toleransi keterlambatan: `ALLOWED_LATENESS_MINUTES = 180` menit (3 jam).
   - Event yang tiba terlambat melebihi 180 menit diisolasi ke topic `dlq` dengan label `failed_stage="watermark_lateness"`.
4. **Strategi Offset & Ack (At-Least-Once Processing):**
   - Auto-commit dinonaktifkan (`enable.auto.commit = False`).
   - Commit offset Kafka dilakukan secara manual **hanya** setelah event selesai disimpan/diteruskan, atau setelah data anomali berhasil diamankan ke DLQ.
5. **Dead Letter Queue (DLQ) & Poison Pill Isolation:**
   - Pesan korup (bukan JSON), payload salah tipe, field wajib hilang, atau event terlewat batas watermark tidak menghentikan consumer loop (*non-blocking*).
   - Seluruh konteks diagnostik (payload asli, stage kegagalan, pesan error, timestamp) dicatat lengkap ke topic `dlq`.

---

## 3. Hasil Pengujian Keandalan

### A. Pengujian Unit & Integrasi Keandalan (`tests/test_reliability.py`)

| No | Skenario Pengujian | Hasil | Catatan / Bukti Verifikasi |
| :---: | :--- | :---: | :--- |
| 1 | **LRU Deduplication Filter** | **PASS** | Memverifikasi cache LRU menolak `event_id` duplikat dan mengevikasi entri tertua saat kapasitas tercapai. |
| 2 | **Retry Helper Success** | **PASS** | Percobaan gagal 2x karena `ConnectionError`, sukses di percobaan ke-3 setelah 2x exponential backoff. |
| 3 | **Retry Helper Max Limit** | **PASS** | Exception permanen dilempar setelah batas `max_retries=2` tercapai tanpa loop tak terhingga. |
| 4 | **Watermark Lateness Tracking** | **PASS** | Event tertunda 60 menit diterima (dalam batas); event tertunda 300 menit ditandai `too_late`. |
| 5 | **Consumer Dedup Integration** | **PASS** | Pesan identik dikirim 2x; pesan 1 diproses (`status="ok"`), pesan 2 di-skip (`status="duplicate"`), offset keduanya di-commit. |
| 6 | **Late Event to DLQ** | **PASS** | Event tertunda 360 menit masuk ke `dlq` dengan reason `watermark_lateness`. |
| 7 | **Inference API Retry Integration** | **PASS** | Koneksi Node D gagal 2x lalu pulih di percobaan ke-3; `retries_attempted` tercatat 2 dan data berhasil sampai. |

---

### B. Simulasi Backlog Catch-up & Consumer Restart (`tests/test_backlog_recovery.py`)

1. **Simulasi Consumer Crash & Restart:**
   - Producer mengisi antrean backlog 10 event ke broker.
   - Consumer 1 dijalankan, memproses 4 event, lalu dimatikan mendadak (simulasi restart). Offset ter-commit di broker: 4.
   - Consumer 2 (proses baru setelah restart) dinyalakan kembali pada consumer group yang sama.
   - **Hasil:** Consumer 2 otomatis resume dari offset 4, memproses sisa 6 event tanpa membaca ulang event 0-3, dan antrean 10 event selesai terproses tuntas (*zero data loss*).
2. **Simulasi Replay Idempotency:**
   - Gelombang 1: Producer mengirim 5 event unik -> seluruh 5 event diproses (`processed_ok = 5`).
   - Gelombang 2 (Replay): Producer mengirim ulang 5 event yang sama persis.
   - **Hasil:** Seluruh 5 event gelombang replay disaring oleh deduplikasi awal (`duplicates_skipped = 5`), storage Bronze tidak terduplikasi, dan offset ter-commit lancar.

---

## 4. Rekapitulasi Test Suite Keseluruhan

Menjalankan `pytest -v` pada seluruh repositori:

```text
======================= 44 passed, 1 warning in 11.22s ========================
tests/test_backlog_recovery.py   -> 2 passed (consumer restart catch-up, replay idempotency)
tests/test_batch_ingest.py       -> 5 passed (health, auth, batch run, idempotency proof)
tests/test_event_contract.py     -> 10 passed (mandatory 6 fields, envelope, key hashing)
tests/test_init_topics.py        -> 3 passed (topic configs, idempotency, listing)
tests/test_reliability.py        -> 7 passed (dedup, retry, watermark, inference integration)
tests/test_replay_reader.py      -> 4 passed (CSV & JSON dataset reader, safe float)
tests/test_schemas.py            -> 7 passed (json schema Draft-07 validation rules)
tests/test_streaming_consumer.py -> 4 passed (dlq routing, poison pill, storage)
tests/test_streaming_producer.py -> 2 passed (pacing, splitting 3 topics, key bytes)
```
