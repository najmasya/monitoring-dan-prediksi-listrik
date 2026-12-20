# Security, Access Matrix, Audit & Threat Checklist (F-16)

Dokumen ini mendefinisikan kontrol keamanan, pembagian peran (*role-based access control*), manajemen secret, isolasi jaringan, audit log, dan *threat checklist* untuk platform **Monitoring dan Prediksi Listrik**.

---

## 1. Access Matrix (RBAC)

### 1.1 API Roles (`serving_api` & `inference_api`)
Autentikasi menggunakan header `Authorization: Bearer <token>` atau `X-API-Key: <token>` yang dikonfigurasi melalui environment variable (`API_ADMIN_TOKEN`, `API_OPERATOR_TOKEN`, `API_VIEWER_TOKEN`). Nilai default `change-me` atau kosong ditolak.

| Peran (`role`) | Env Token | `serving_api` Read (`GET /demand*`, `/generation-mix`, `/kpi/summary`, `/lineage`, `/catalog`, `/metadata`) | `inference_api` Write (`POST /predict`, `POST /weather`) | Admin & Audit (`GET /admin/audit`, `GET /admin/security-status`) | Job Runner (`batch_ingest`, `trainer`) |
|---|---|---|---|---|---|
| **anonymous** (tanpa/salah token) | — | **401 Unauthorized** | **401 Unauthorized** | **401 Unauthorized** | **401/403** |
| **viewer** | `API_VIEWER_TOKEN` | **200 OK** (Allow) | **403 Forbidden** | **403 Forbidden** | **403 Forbidden** |
| **operator** | `API_OPERATOR_TOKEN` | **200 OK** (Allow) | **200 OK** (Allow) | **403 Forbidden** | `JOB_RUNNER_TOKEN` |
| **admin** | `API_ADMIN_TOKEN` | **200 OK** (Allow) | **200 OK** (Allow) | **200 OK** (Allow) | **Allow** |

> Endpoint `/health` dan `/metrics` dibiarkan terbuka pada jaringan internal/monitoring agar Docker `HEALTHCHECK` dan Prometheus scraper dapat berjalan tanpa eksposur data bisnis.

### 1.2 Database & Object Storage Roles
- **PostgreSQL Serving (`infra/postgres/serving/01-roles.sh` & `02-schema.sql`)**:
  - `app_writer`: hak tulis (`USAGE, CREATE, ALL ON ALL TABLES`) pada schema `stream`, `serving`, `meta` (dipakai `inference_api` dan Airflow publisher).
  - `serving_ro`: hak baca saja (`SELECT`) pada schema `stream`, `serving`, `meta` (dipakai `serving_api`).
- **MinIO (`infra/minio/init-buckets.sh`)**:
  - `MINIO_APP_ACCESS_KEY` (`pipeline`): service account dengan policy `readwrite` (aplikasi tidak memakai `MINIO_ROOT_USER`).

---

## 2. Secret Management & Isolasi Jaringan

- **Secret di luar Git:** Seluruh kredensial (`.env`, API key Electricity Maps, password Postgres/MinIO/Airflow, `JOB_RUNNER_TOKEN`, `API_*_TOKEN`, `TELEGRAM_BOT_TOKEN`) disimpan di `.env` yang masuk `.gitignore`.
- **Validasi startup:** `services/trainer` menolak start jika `JOB_RUNNER_TOKEN` kosong atau masih `change-me`. API middleware menolak token `change-me`.
- **Pembatasan Port & Jaringan Demo:**
  - Pada mode **multi-node** (`deploy/node-*/docker-compose.yml`), port service hanya di-bind ke **IP Tailscale** masing-masing node (`NODE_*_TS_IP`) dan dikontrol lewat `infra/tailscale/acl.hujson`, sehingga tidak terekspos ke WiFi/LAN publik.
  - Pada mode **single-node** (`deploy/single-node/docker-compose.yml`), port hanya di-bind ke `127.0.0.1` (loopback lokal), dan komunikasi antar-container menggunakan Docker internal bridge network.

---

## 3. Audit Logging

Setiap request ke endpoint terproteksi pada `inference_api`, akses endpoint sensitif (`/admin/*`, `/lineage`, `/catalog`, `/metadata`) pada `serving_api`, serta seluruh kegagalan autentikasi/otorisasi (`401` dan `403`) dicatat dalam format JSON terstruktur (`event: "api_audit"`):

```json
{
  "event": "api_audit",
  "timestamp": "2026-12-19T09:20:00+00:00",
  "service": "serving_api",
  "role": "viewer",
  "method": "GET",
  "path": "/admin/audit",
  "status_code": 403,
  "outcome": "forbidden",
  "client_ip": "127.0.0.1"
}
```

Log dapat diaudit secara real-time melalui stdout container dan endpoint `GET /admin/audit` (khusus peran `admin`).

---

## 4. Threat Checklist & Mitigasi

| No | Ancaman / Risiko | Dampak | Mitigasi Saat Ini | Status |
|---|---|---|---|---|
| 1 | Kebocoran kredensial di repository Git | Akses tidak sah ke DB, MinIO, API | `.env` di-ignore oleh `.gitignore`, hanya `.env.example` dengan placeholder `change-me` yang di-commit | Mitigated |
| 2 | Akses API tanpa autentikasi / privilege escalation | Pembacaan metadata sensitif atau injeksi prediksi palsu | Middleware RBAC (`401`/`403`) dengan perbandingan token `hmac.compare_digest` | Mitigated |
| 3 | Penyalahgunaan hak akses DB oleh Serving API | Modifikasi atau penghapusan data Gold/Lineage | `serving_api` menggunakan role `serving_ro` (read-only `SELECT`) | Mitigated |
| 4 | Eksposur port internal ke jaringan publik/WiFi | Serangan langsung ke Kafka/Postgres/MinIO | Port di-bind ke `127.0.0.1` (single-node) atau IP Tailscale + ACL (multi-node) | Mitigated |
| 5 | Payload numerik invalid / NaN / Infinity pada `/predict` | Korupsinya data `fact_prediction` & error model | Validasi Pydantic + pengecekan `math.isfinite` & `>= 0` (HTTP `422`) | Mitigated |
| 6 | Token statis tanpa rotasi & HTTP tanpa TLS di loopback lokal | Risiko penyadapan jika dipakai di jaringan terbuka | Gunakan Tailscale WireGuard tunnel antar node; rotasi token via `make secrets` | Accepted for local demo |
