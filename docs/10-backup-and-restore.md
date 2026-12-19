# Backup, Restore & Disaster Recovery Runbook (F-17)

Dokumen ini mendefinisikan state yang dipertahankan, prosedur backup/restore terotomatisasi, verifikasi checksum *before-after*, serta prosedur uji *restart* komponen.

---

## 1. Inventaris State yang Dipertahankan

| Komponen | Lokasi / Volume | Isi State | Cara Backup |
|---|---|---|---|
| **PostgreSQL Serving** (`postgres-serving`) | Docker volume `postgres-serving-data` | Schema `stream.fact_prediction`, `serving.*` (Gold marts), `meta.catalog`, `meta.lineage` | `pg_dump --clean --if-exists` |
| **PostgreSQL Airflow** (`postgres-airflow`) | Docker volume `postgres-airflow-data` | DAG runs, task instances, XCom, connections | `pg_dump --clean --if-exists` |
| **PostgreSQL MLflow** (`postgres-mlflow`) | Docker volume `postgres-mlflow-data` | Experiments, runs, metrics, registered models (`champion_*`) | `pg_dump --clean --if-exists` |
| **Object Store MinIO** (`minio`) | Docker volume `minio-data` | Bucket `lake` (Bronze/Silver/Gold Parquet), `mlflow-artifacts`, `dq-reports`, `quarantine` | `mc mirror` |
| **Kafka** (`kafka`) | Docker volume `kafka-data` | Consumer group offsets (`grid-consumer`), topik `demand`, `generation`, `fuel_generation`, `dlq` | `kafka-consumer-groups.sh --describe` |
| **Konfigurasi** | Lokal host | `.env` (secret, di luar Git) & `deploy/*/docker-compose.yml` | Disimpan di secret vault/offline |

---

## 2. Perintah Backup & Restore

Gunakan script [infra/scripts/backup-restore.ps1](../infra/scripts/backup-restore.ps1):

### 2.1 Membuat Backup + Manifest Checksum
```powershell
.\infra\scripts\backup-restore.ps1 -Action backup
```
Output tersimpan di `backups/<timestamp>/` berisi:
- `postgres-serving.sql`, `postgres-airflow.sql`, `postgres-mlflow.sql`
- `kafka-offsets.txt`
- `minio/{lake,mlflow-artifacts,dq-reports,quarantine}/`
- `manifest.json` (daftar file, ukuran byte, SHA-256 checksum, dan `serving_row_counts_before`)

### 2.2 Melakukan Restore + Verifikasi Checksum
```powershell
.\infra\scripts\backup-restore.ps1 -Action restore -BackupDir .\backups\<timestamp>
```
Script otomatis memvalidasi SHA-256 seluruh file terhadap `manifest.json` sebelum melakukan restore ke PostgreSQL, lalu mencetak perbandingan row count **before vs after**.

### 2.3 Uji Restart Komponen (Fault Recovery)
```powershell
.\infra\scripts\backup-restore.ps1 -Action verify-restart -Service consumer
```

---

## 3. Template Bukti Eksekusi (Diisi Saat Uji Stack)

| Tahap | Timestamp (UTC) | Detail / Checksum / Row Count | Status |
|---|---|---|---|
| Backup dibuat | *(isi saat run)* | `manifest.json` SHA-256 | Pending run |
| Simulasi gangguan / restart | *(isi saat run)* | `docker compose stop/start consumer` | Pending run |
| Restore & Verifikasi | *(isi saat run)* | `serving_row_counts_before == after` | Pending run |
