# Handoff Checklist — Langkah Lanjutan Sebelum Pengumpulan & Demo

Dokumen ini berisi ringkasan apa yang **sudah selesai** di repository dan apa yang **masih harus dijalankan** oleh anggota tim berikutnya untuk mengambil bukti live (*screenshots, logs, checksums, benchmark*) serta menyusun laporan/presentasi.

---

## 1. Yang Sudah Selesai di Repository
- **Pipeline Utama (F-01 s.d. F-14):** Batch & stream ingest, Kafka + DLQ, Medallion (`bronze/silver/gold` Parquet), DQ Gate, Postgres Serving (`serving.*`, `stream.*`, `meta.*`), MLflow + Trainer + Inference API, Serving API, Streamlit Dashboard, dan Prometheus/Grafana/Alertmanager.
- **RBAC & Audit Log (F-16):** Middleware `401`/`403` + structured audit log di `serving_api` & `inference_api`, unit test `tests/test_security_rbac.py`, dan `docs/08-security-and-audit.md`.
- **Unit Test & Coverage (F-18):** `pytest` lulus dengan coverage **65%** (syarat minimal 40%).
- **Profiling & Benchmark (F-19):** Full benchmark 5 frekuensi tercatat di eksperimen MLflow `model_benchmark`; profiling serving, stream, batch, dan resource beserta analisis trade-off tersedia di `docs/13-f19-profiling-and-benchmark.md`.
- **Dokumentasi Wajib:**
  - `docs/09-architecture-decisions-and-resource-budget.md` (ADR-01..05 & Resource Budget)
  - `docs/10-backup-and-restore.md` + `infra/scripts/backup-restore.ps1` (F-17)
  - `docs/11-data-dictionary-and-governance.md` (F-06/F-09)
  - `docs/12-evidence-table-f01-f20.md` (F-20)
  - `README.md`, `docs/01-pembagian-kerja.md`, `docs/02-tailscale.md` sudah disesuaikan ke topologi **Single-Node**.

---

## 2. Yang Belum & Harus Dilakukan Berikutnya

### Langkah A — Siapkan `.env` di Mesin Baru
Karena `.env` tidak ikut di-commit ke Git, salin `.env.example` ke `.env` lalu pastikan variabel berikut terisi (bukan `change-me` / kosong):
- `JOB_RUNNER_TOKEN=energy-runner-2026`
- `API_AUTH_ENABLED=true`
- `API_ADMIN_TOKEN=energy-admin-2026`
- `API_OPERATOR_TOKEN=energy-operator-2026`
- `API_VIEWER_TOKEN=energy-viewer-2026`
- `MLFLOW_DB_PASSWORD=change-me` (atau password lain yang sama dengan volume)
- `TELEGRAM_BOT_TOKEN=<token-bot-telegram>` & `TELEGRAM_CHAT_ID=<chat-id-telegram>` (untuk uji alert **F-15**)

### Langkah B — Nyalakan Stack Single-Node
```powershell
docker compose --env-file .env -f deploy/single-node/docker-compose.yml up -d --build
docker compose --env-file .env -f deploy/single-node/docker-compose.yml ps
```
*(Build pertama kali memakan waktu ~10–25 menit; setelah itu cepat karena cache Docker).*

### Langkah C — Ambil Bukti Live (Untuk Laporan & PPT)
1. **Screenshot Layanan Utama (F-01, F-13, F-14):**
   - Airflow (`http://127.0.0.1:18080`): DAG berjalan & status sukses.
   - MLflow (`http://127.0.0.1:5000`): Eksperimen & model champion.
   - Dashboard Streamlit (`http://127.0.0.1:8501`): KPI, filter waktu/zona, freshness, dan prediksi ML.
   - Grafana (`http://127.0.0.1:3000`) & Prometheus (`http://127.0.0.1:9090`): Metrik pipeline, lag Kafka, latency API.
2. **Uji Keamanan RBAC Live (F-16):**
   ```powershell
   curl.exe -i http://127.0.0.1:8001/dimensions                                              # harus 401
   curl.exe -i -H "Authorization: Bearer energy-viewer-2026" http://127.0.0.1:8001/admin/audit  # harus 403
   curl.exe -i -H "Authorization: Bearer energy-admin-2026" http://127.0.0.1:8001/admin/audit   # harus 200
   ```
3. **Uji 3 Alert End-to-End (F-15):**
   - Simulasikan 3 kondisi error (mis. stop 1 service untuk `ServiceProbeFailed`, buat lag Kafka untuk `KafkaDemandConsumerLag`, dan trigger gagal job untuk `TrainerJobFailed`), lalu screenshot notifikasi **trigger -> masuk Telegram -> resolved**.
4. **Uji Backup, Restore & Restart (F-17):**
   ```powershell
   .\infra\scripts\backup-restore.ps1 -Action backup
   .\infra\scripts\backup-restore.ps1 -Action verify-restart -Service consumer
   .\infra\scripts\backup-restore.ps1 -Action restore -BackupDir .\backups\<timestamp>
   ```
   Catat hasil checksum *before-after* dan durasi pemulihan ke `docs/10-backup-and-restore.md` / laporan.
### Langkah D — Finalisasi Laporan & Video Demo (F-20)
- Susun **Laporan Akhir** + **PPT Ringkas** berisi arsitektur Single-Node, ADR-01..05, Data Dictionary, Evidence Table (`docs/12-evidence-table-f01-f20.md`), daftar kontribusi tim, serta seluruh screenshot dari Langkah C.
- Rekam **Video Demo** (alur end-to-end, quality gate, inference, security `401`/`403`, restart/restore, dan alert Telegram).
