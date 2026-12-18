# Menjalankan Full Stack Single-Node

Jalankan perintah dari root repo di PowerShell. Stack ini menjalankan Kafka, MinIO, Airflow, MLflow, trainer, Postgres serving, Inference API, Serving API, dan dashboard Streamlit tanpa Tailscale. Jaringan dan volume terpisah dari deployment empat node; data lama tidak dipindahkan.

Ikuti langkah 1 sampai 6 untuk menjalankan alur **Electricity Maps -> Kafka -> MinIO -> Airflow -> MLflow -> API -> dashboard**. Langkah 7 dan 8 hanya diperlukan jika ingin membuat Gold stream atau Gold cuaca di MinIO; keduanya bukan syarat prediksi live.

## 1. Siapkan konfigurasi

Pastikan Docker Desktop sedang berjalan dan `docker compose version` berhasil. Jalankan semua perintah di bawah dari root `PROJEK` dalam sesi PowerShell yang sama agar variabel `$stack` tetap tersedia.

Gunakan `.env.example` sebagai acuan. Jika belum ada `.env`, buat dengan `if (-not (Test-Path -LiteralPath '.env')) { Copy-Item -LiteralPath '.env.example' -Destination '.env' }`. Jangan timpa `.env` yang sudah dipakai.

| Variabel | Pengaturan single-node |
|---|---|
| `JOB_RUNNER_TOKEN` | Kosong di template; wajib diisi dengan token acak, bukan `change-me`. Batch ingest dan trainer memakai token ini pada header `X-Token`. |
| `MINIO_ROOT_PASSWORD`, `MINIO_APP_SECRET_KEY` | Ganti placeholder; gunakan setidaknya 8 karakter. |
| `AIRFLOW_DB_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_ADMIN_PASSWORD` | Isi dengan nilai sendiri, bukan nilai contoh. Gunakan Fernet key yang valid dan password database URL-safe. |
| `MLFLOW_DB_PASSWORD`, `SERVING_DB_ADMIN_PASSWORD`, `SERVING_WRITER_PASSWORD`, `SERVING_RO_PASSWORD` | Ganti placeholder. Password database MLflow harus URL-safe karena dipakai di URI. |
| `ELECTRICITY_MAPS_API_KEY` | Isi dengan API key yang punya akses ke `power-breakdown/latest` untuk zona yang dipilih (default `ID`). Boleh kosong untuk replay offline. |
| `PRODUCER_INGESTION_MODE`, `LIVE_POLL_INTERVAL_SECONDS` | Default Compose `live` dengan jeda `3600` detik. Set `PRODUCER_INGESTION_MODE=replay` untuk mode offline. `INGESTION_MODE` terpisah untuk batch ingest (default `replay`). |
| `INFERENCE_URL`, `PUBLISH_POSTGRES` | Biarkan `INFERENCE_URL=` kosong saat startup: consumer tetap menyimpan Bronze tanpa forwarding. Biarkan `PUBLISH_POSTGRES=true` (default) agar DAG medallion memublikasikan mart yang lolos DQ ke Postgres serving. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `NODE_*_TS_IP` | Telegram opsional, boleh kosong. IP Tailscale tidak diperlukan; Compose memakai nama service untuk koneksi internal. |

Pastikan variabel PowerShell seperti `$env:INFERENCE_URL` tidak menimpa nilai `.env`. Untuk volume yang sudah terinisialisasi, gunakan kredensial yang cocok dengan data yang ada. Mengubah `.env` tidak merotasi password Postgres atau menjalankan ulang skrip `/docker-entrypoint-initdb.d`. Untuk volume Postgres serving yang sudah ada, terapkan skrip yang belum pernah dijalankan dari `infra/postgres/serving/03-stream-enhance.sql`, `04-weather.sql`, dan `05-live-demand.sql` secara berurutan sebagai pemilik skema sebelum mengaktifkan forwarding. Volume baru menjalankannya otomatis.

Konfigurasi awal untuk beban listrik live:

```dotenv
ELECTRICITY_MAPS_ZONE=ID
PRODUCER_INGESTION_MODE=live
LIVE_POLL_INTERVAL_SECONDS=3600
INGESTION_MODE=replay
PUBLISH_POSTGRES=true
INFERENCE_URL=
```

`INGESTION_MODE=replay` menjaga batch ingest tetap membaca data historis lokal; stream listrik tetap live karena memakai `PRODUCER_INGESTION_MODE`.

## 2. Nyalakan stack

```powershell
$stack = @('--env-file', '.env', '-p', 'energy-intel-single-node', '-f', 'deploy/single-node/docker-compose.yml')
docker compose @stack config --quiet
docker compose @stack up -d --build
docker compose @stack ps -a
```

Pertahankan `-p energy-intel-single-node` walaupun `.env` menetapkan `COMPOSE_PROJECT_NAME` lain. `up` dapat dijalankan ulang dengan volume yang sama; untuk berhenti gunakan `docker compose @stack stop` atau `docker compose @stack down` tanpa `-v`. Jangan hapus volume untuk memuat konfigurasi baru. `kafka-init`, `minio-init`, dan `airflow-init` memang selesai dengan exit code 0. Status `healthy` container inference belum membuktikan model termuat.

| Service | Port default pada `127.0.0.1` | Override |
|---|---:|---|
| Airflow | 18080 | `AIRFLOW_WEB_PORT` |
| MinIO API / konsol | 9000 / 9001 | `MINIO_API_PORT` / `MINIO_CONSOLE_PORT` |
| Batch ingest | 8081 | `BATCH_INGEST_PORT` |
| MLflow | 5000 | `MLFLOW_PORT` |
| Trainer | 8082 | `TRAINER_PORT` |
| Postgres serving | 5432 | `SERVING_DB_PORT` |
| Inference API | 8000 | `INFERENCE_API_PORT` |
| Serving API | 8001 | `SERVING_API_PORT` |
| Dashboard | 8501 | `DASHBOARD_PORT` |

## 3. Isi riwayat beban

Contoh ini memakai port default; sesuaikan URL host jika port diubah. Jika partisi historis sudah lengkap di `bronze/batch/electricity/`, lewati `POST /run` dan langsung jalankan `medallion_pipeline`. Jika belum, muat `data/batch_raw.json` melalui batch ingest. Untuk memuat seluruh rentang, gunakan `POST /run` tanpa tanggal. Untuk interval tertentu, gunakan DAG `dag_batch_ingestion`.

```powershell
$secret = Read-Host 'JOB_RUNNER_TOKEN' -AsSecureString
$token = [System.Net.NetworkCredential]::new('', $secret).Password
$headers = @{ 'X-Token' = $token }
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8081/run' -Headers $headers `
  -ContentType 'application/json' -Body '{"dataset":"all","batch_id":"electricity_historical_full"}'
Remove-Variable secret, token, headers
```

Di Airflow (`http://127.0.0.1:18080`), aktifkan dan picu `medallion_pipeline` secara manual. Tunggu Bronze -> Silver -> Gold, `data_quality_gate`, lalu `publish_to_postgres` sukses. Cek `gold/marts/demand_hourly.parquet` di MinIO dan isi `http://127.0.0.1:8001/demand?ba=ID&limit=5` untuk memastikan mart demand sudah terpublikasi. Training hourly membaca mart listrik ini, bukan Gold stream atau fitur cuaca.

## 4. Latih dan verifikasi model

Gunakan pasangan `MLFLOW_MODEL_NAME=demand_hourly_forecaster` dan `MLFLOW_MODEL_ALIAS=champion_hourly` agar konfigurasi inference/dashboard cocok dengan default `HOURLY_MODEL_NAME` dan `HOURLY_MODEL_ALIAS` trainer. `TRAIN_SPLIT` default `0.70,0.15,0.15`; `PROMOTION_AUTO=true` mengizinkan promosi, tetapi kandidat tetap harus lolos evaluasi. Endpoint `/hourly-train` tidak menerima konfigurasi JSON; trainer membaca konfigurasi saat start.

```powershell
$secret = Read-Host 'JOB_RUNNER_TOKEN' -AsSecureString
$token = [System.Net.NetworkCredential]::new('', $secret).Password
$headers = @{ 'X-Token' = $token }
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8082/hourly-train' -Headers $headers
Remove-Variable secret, token, headers
```

Di MLflow (`http://127.0.0.1:5000`), buka **Models** dan pastikan alias `champion_hourly` pada `demand_hourly_forecaster` menunjuk ke versi model. Respons training sukses saja tidak menjamin ada promosi. Setelah alias tersedia atau berubah, restart inference agar memuat versi tersebut, lalu periksa isi respons health:

```powershell
docker compose @stack restart inference-api
Invoke-RestMethod 'http://127.0.0.1:8000/health'
```

Lanjutkan hanya jika `status=ok`, `db_ok=true`, `model_loaded=true`, `model_version=demand_hourly_forecaster@champion_hourly`, dan `model_version_number` cocok dengan versi alias di MLflow. HTTP 200 dengan `status=degraded` bukan bukti siap. Jika model belum termuat, periksa `docker compose @stack logs --tail 100 inference-api trainer mlflow` sebelum membuka forwarding.

### Prediksi harian dan mingguan

Model periodik memakai hari dan minggu kalender `Asia/Jakarta`. Setiap horizon melatih model rata-rata demand dan peak demand secara independen; total energi diturunkan secara konsisten sebagai rata-rata MW dikali 24 atau 168 jam. Hanya hari dengan tepat 24 observasi unik dan minggu Senin-Minggu dengan tepat 168 observasi unik yang dipakai.

```powershell
$secret = Read-Host 'JOB_RUNNER_TOKEN' -AsSecureString
$token = [System.Net.NetworkCredential]::new('', $secret).Password
$headers = @{ 'X-Token' = $token }
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8082/daily-train' -Headers $headers
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8082/weekly-train' -Headers $headers
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8082/daily-forecast' -Headers $headers
Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8082/weekly-forecast' -Headers $headers
Remove-Variable secret, token, headers
```

Model yang lolos tersedia sebagai `champion_daily_avg`, `champion_daily_peak`, `champion_weekly_avg`, dan `champion_weekly_peak`. Forecast ditulis ke `gold/marts/demand_forecast_daily.parquet` dan `gold/marts/demand_forecast_weekly.parquet`.

Untuk database serving yang sudah memiliki volume, terapkan tabel periodik sekali lalu publikasikan kedua forecast:

```powershell
docker compose @stack exec -T postgres-serving sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/06-periodic-forecast.sql'
docker compose @stack exec -T -e PYTHONPATH=/opt/airflow/dags airflow-scheduler python -c "from utils.postgres_writer import publish_periodic_forecasts_to_postgres; print(publish_periodic_forecasts_to_postgres())"
```

Hasil dapat dibaca melalui `/forecast/periodic?horizon=daily&ba=ID` dan `/forecast/periodic/latest?horizon=weekly&ba=ID`. Dashboard Forecast menampilkan rata-rata demand MW, total energi MWh, dan peak demand MW.

## 5. Aktifkan prediksi live

Set `INFERENCE_URL=http://inference-api:8000` di `.env` setelah verifikasi model. Gunakan alamat internal ini, bukan port host atau `127.0.0.1`. Terapkan perubahan hanya ke consumer, tanpa menghapus volume:

```powershell
docker compose @stack up -d --no-deps --force-recreate consumer
docker compose @stack logs --tail 100 producer consumer inference-api
Invoke-RestMethod 'http://127.0.0.1:8001/predictions?ba=ID&status=ok&limit=10'
```

Verifikasi baris dari **event baru**: `status=ok`, model champion (bukan `naive-persistence`), dan `target_ts` satu jam setelah `event_ts`. Observasi live menambah riwayat demand di Postgres sebelum inferensi, dan publikasi batch tidak menimpa observasi live. Forwarding mengikuti pemrosesan pesan demand, bukan backfill Bronze; event yang sudah dikonsumsi saat forwarding mati tidak otomatis dikirim ulang. Jika tiga percobaan HTTP gagal, pesan dikirim ke DLQ untuk pemeriksaan dan replay manual. Untuk menonaktifkan, kosongkan kembali `INFERENCE_URL` dan jalankan ulang perintah `up` untuk consumer.

## 6. Cek dashboard

Buka dashboard `http://127.0.0.1:8501`. Pastikan **Serving API** dan **MLflow (C)** tampil Online. Pilih zona `ID`, cek data historis di **Demand Monitoring**, alias di **Models**, dan event, model, serta status prediksi di **Prediction Stream**. Cocokkan filter dengan waktu event UTC. Bila filter dashboard dibatasi rentang demand historis, cek event live yang lebih baru langsung lewat `/predictions`. Grafik actual vs predicted bisa belum tampil walaupun prediksi tersimpan, jika observasi untuk jam target belum tersedia.

Menu **Data Masuk** menampilkan 50 observasi beban listrik per zona atau cuaca per kota dari Bronze MinIO selama tujuh tanggal UTC terakhir. Tampilan diperbarui setiap 15 detik dan tidak bergantung pada hasil prediksi. Untuk mengaktifkannya, isi `MINIO_SERVING_SECRET_KEY` dengan nilai acak yang berbeda dari kredensial MinIO lain. Pada stack yang sudah berjalan, jalankan `docker compose @stack run --rm --no-deps minio-init` untuk membuat akun baca terbatas, lalu `docker compose @stack up -d --build --no-deps serving-api dashboard`. Aktifkan `weather-stream` untuk menerima observasi cuaca baru.

### Tampilkan hasil test historis (opsional)

Untuk mengisi **Forecast → Test historis** dengan hasil uji model aktif, jalankan dari root repo:

```powershell
docker compose @stack build trainer
docker compose @stack run --rm --no-deps -e OMP_NUM_THREADS=2 trainer python -m app.test_evaluation
docker compose @stack exec -T -e PYTHONPATH=/opt/airflow/dags airflow-scheduler python -c "from utils.postgres_writer import publish_forecast_test_to_postgres; print(publish_forecast_test_to_postgres())"
```

Ekspor memakai periode test dan versi dataset yang tercatat di MLflow. Ini tidak mengubah model aktif atau data stream.

## 7. Buat Gold listrik stream (opsional)

Live mengambil observasi terbaru, bukan mengambil seluruh jam sejak poll sebelumnya. Timestamp sumber dipertahankan; timestamp yang sudah dipublikasikan dilewati selama proses producer berjalan. Data sumber yang belum berubah, API yang gagal, atau downtime dapat meninggalkan jam kosong. Tidak ada backfill jam yang terlewat dari polling ini. Batch historis yang berakhir sebelum event live tidak menyediakan lag di celah tersebut; cek cakupan history sebelum menilai prediksi atau membandingkannya dengan observasi.

Replay membaca rekaman historis lokal (default `data/sample_electricity_maps.csv` jika `ELECTRICITY_MAPS_REPLAY_FILE` tidak diatur) dan mempertahankan timestamp aslinya. `REPLAY_INTERVAL_SECONDS` (default `2.0`) hanya mengatur laju kirim. Replay selesai di akhir file; service dengan kebijakan restart bisa mulai dari awal lagi, bukan lanjut dari posisi terakhir. Untuk uji Bronze/Silver/Gold offline, biarkan forwarding mati. Jika forwarding dinyalakan, hasil dari replay tetap merupakan simulasi historis, bukan prediksi atas data live.

Setelah mengganti `PRODUCER_INGESTION_MODE` di `.env`, terapkan dengan `docker compose @stack up -d --no-deps producer` dan cek mode di log. Compose meneruskan pengaturan ini ke `INGESTION_MODE` di dalam container producer saja.

Setelah event listrik mendarat di Bronze, aktifkan dan picu `stream_to_silver` secara manual dengan `{"date":"2026-12-12"}` sebagai contoh. Gunakan tanggal UTC **event** yang benar-benar ada di MinIO, bukan tanggal saat menjalankan DAG. DAG membaca partisi itu, menulis `silver/stream/<topic>/YYYY-MM-DD/data.parquet`, lalu `gold/stream/marts/<mart>/YYYY-MM-DD/data.parquet` untuk topik yang tersedia (`demand_observations`, `generation_observations`, `generation_by_fuel`). Cek task Silver/Gold dan objek di MinIO; jalur ini tidak menjalankan ingest, training, atau publish Postgres.

## 8. Jalankan pipeline cuaca (opsional)

### Cuaca live

```powershell
docker compose @stack up -d weather-stream
```

Service ini mengambil data Open-Meteo dan menulis langsung ke MinIO. Polling cuaca menggunakan jeda 60 detik secara default. Timestamp sumber, bukan waktu polling, menentukan kunci objek. Naikkan `WEATHER_POLL_INTERVAL` jika kuota API membatasi pengambilan.

### Backfill cuaca historis

```powershell
docker compose @stack run --rm weather-backfill --checkpoint
```

Default: ERA5 per jam untuk 12 kota dari `2021-11-09T16:00:00Z` hingga `2026-11-09T15:00:00Z` (inklusif). `--checkpoint` melewati partisi yang sudah selesai dengan parameter yang sama. Jangan menjalankan rentang parsial untuk bulan yang sama pada bucket data utama: partisi kota-bulan akan diganti.

### Penyimpanan dan Silver

| Jalur | Prefix di bucket `lake` |
|---|---|
| Batch cuaca | `bronze/batch/weather/city=<kota>/month=YYYY-MM/` |
| Batch listrik | `bronze/batch/electricity/` |
| Stream cuaca | `bronze/stream/weather/city=<kota>/date=YYYY-MM-DD/` |
| Stream listrik | `bronze/stream/electricity/<topic>/date=YYYY-MM-DD/` |

Di UI Airflow, aktifkan lalu picu DAG `weather_demand_to_silver` dengan konfigurasi `{"mode":"batch","month":"2024-01"}` atau `{"mode":"stream","date":"2026-12-12"}`. Hasil berada di `silver/<mode>/weather_demand/zone=ID/<partisi>/data.parquet`. DAG menghasilkan satu baris per jam UTC yang punya data beban, memakai bobot katalog 12 kota dan mencatat cakupan bobot per variabel. Jika data kota tidak tersedia, nilainya bukan nol. Curah hujan stream adalah nilai sampel terpilih, bukan penjumlahan curah hujan satu jam.

Cuaca live hanya cocok digabung dengan stream listrik yang punya timestamp sepadan; jangan gabungkan cuaca sekarang dengan replay historis. Untuk penelitian historis, gunakan Silver batch. DAG Silver cuaca dijalankan manual dan terpisah dari forwarding inferensi.

### Gabungkan Silver historis dan stream

Setelah Silver batch dan/atau stream tersedia, aktifkan dan trigger DAG `weather_demand_combine_silver`. Gunakan `{"month":"2026-12"}` untuk satu bulan UTC atau `{}` untuk seluruh bulan yang tersedia (kosongkan kolom `month` pada form, jangan ketik `null`). Hasilnya ada di bucket `lake`, pada `silver/combined/weather_demand/zone=ID/month=YYYY-MM/data.parquet`. Cek `rows` dan `partitions` di XCom untuk memastikan file ditulis.

Hasil berisi satu baris per jam UTC yang tersedia. Jika jam bertumpuk, baris dengan beban terisi diprioritaskan, lalu batch jika kedua baris sama-sama terisi atau kosong. Kolom `source` menandai asal baris. Curah hujan batch (`precipitation_hourly`) dan sampel stream (`precipitation_sample`) memiliki kolom cakupan masing-masing karena definisinya berbeda. Rerun mengganti partisi gabungan bulan yang diproses; sumber Silver dan Gold yang ada tidak berubah.

### Gold untuk penelitian

Aktifkan dan picu DAG `weather_demand_to_gold` dengan `{"month":"2024-01"}` untuk satu bulan UTC atau `{}` untuk semua partisi Silver batch. Hasil ditulis ke `gold/batch/features/weather_demand_hourly/zone=ID/month=YYYY-MM/data.parquet`; rerun mengganti partisi yang sama.

Gold mempertahankan target `total_load_mw` dan cakupan setiap variabel cuaca. Fiturnya mencakup kalender WIB (hari libur publik Indonesia dari `holidays`, tanpa cuti bersama), `heat_above_26c`, lag beban 1/24/168 jam, dan rata-rata 24 jam sebelumnya. Lag membaca partisi sebelumnya bila tersedia; jam yang hilang tidak diisi dengan nol, dan rolling memerlukan 24 nilai beban lengkap. Cuaca pada jam target hanya untuk analisis historis, bukan input prakiraan live.

## 9. Monitoring Prometheus (opsional)

Setelah stack utama berjalan, aktifkan profil monitoring dari sesi PowerShell yang sama:

```powershell
docker compose @stack --profile monitoring --profile weather-stream up -d producer consumer trainer weather-stream prometheus alertmanager blackbox-exporter kafka-exporter postgres-airflow-exporter postgres-mlflow-exporter postgres-serving-exporter
```

Perintah ini dapat membuat ulang producer dan consumer agar endpoint heartbeat internal tersedia. Kafka dan volume data tidak dihapus. Buka [Prometheus](http://127.0.0.1:9090), [Targets](http://127.0.0.1:9090/targets), dan [Alerts](http://127.0.0.1:9090/alerts). Port host bisa diubah dengan `PROMETHEUS_PORT`. Exporter tidak memublikasikan port ke host. Prometheus menyimpan riwayat selama 15 hari pada volume terpisah.

| Sinyal | Query atau sumber |
|---|---|
| Metrik HTTP inference dan serving | `http_requests_total`, `http_request_duration_seconds_bucket` |
| Ketersediaan HTTP MinIO, MLflow, batch ingest, trainer, dashboard, dan kedua API | `probe_success`; ini memeriksa respons health, bukan keberhasilan job |
| Airflow webserver, scheduler, dan metadata DB | `probe_success{module="airflow_health"}` memeriksa isi JSON `/health` |
| Heartbeat producer dan consumer | `time() - stream_worker_heartbeat_timestamp_seconds` |
| Kafka consumer lag | `kafka_consumergroup_lag{topic="demand"}` (sesuaikan jika topik diubah) |
| Database Airflow, MLflow, dan serving | `pg_up` dan statistik PostgreSQL |
| Usia observasi live dan prediksi terakhir | `time() - pipeline_live_demand_latest_timestamp_seconds` dan `time() - pipeline_stream_prediction_latest_timestamp_seconds`; timestamp `0` berarti belum ada data |
| Jumlah baris prediksi tersimpan | `pipeline_stream_prediction_rows` per status |
| Outcome prediksi 15 menit | `pipeline_stream_prediction_window_rows` per status |
| Job dan promosi trainer | `pipeline_job_runs_total`, `pipeline_job_duration_seconds`, `pipeline_job_last_success_timestamp_seconds`, dan `ml_promotion_total` |
| Polling dan freshness cuaca per kota | `weather_poll_total`, `weather_poll_duration_seconds`, dan `weather_last_success_timestamp_seconds` |
| Freshness forecast daily/weekly | `pipeline_periodic_forecast_generated_timestamp_seconds` dan `pipeline_periodic_forecast_period_start_timestamp_seconds` |
| Konsistensi forecast periodik | `pipeline_periodic_forecast_peak_violations` dan `pipeline_periodic_forecast_energy_violations` |
| Kelengkapan periode WIB terakhir | `pipeline_period_completeness_observed_hours` dibandingkan dengan `pipeline_period_completeness_expected_hours` |
| Pengiriman Telegram | `alertmanager_notifications_total` dan `alertmanager_notifications_failed_total` |

Untuk probe HTTP, `up=1` berarti Prometheus bisa membaca hasil probe; `probe_success=1` baru berarti target lulus. Alert freshness ditujukan untuk mode live; replay atau Gold historis yang belum diperbarui akan memicu peringatan target forecast dan completeness secara sengaja. Alert diteruskan ke Alertmanager internal; notifikasi keluar mengikuti receiver lokal yang dikonfigurasi. Job sekali jalan (`*-init`, `weather-backfill`) tidak menjadi target tetap.

### Dashboard Grafana (opsional)

Setelah stack utama dan profil `monitoring` berjalan, jalankan dari root proyek:

```powershell
docker compose @stack --profile grafana up -d --no-deps grafana
```

Buka [Energy Intelligence - Monitoring](http://127.0.0.1:3000/d/energy-monitoring/energy-intelligence-monitoring). Pada login pertama, gunakan `admin` / `admin`, lalu ganti kata sandi. Grafana hanya mendengarkan di loopback host; ubah `GRAFANA_PORT` di `.env` bila port 3000 sudah dipakai. Pengaturan pengguna tersimpan di volume `grafana_data`.

Sumber data Prometheus dan dashboard dikonfigurasi otomatis. Dashboard merangkum scrape/probe, trafik dan latensi API, Kafka lag, usia observasi dan forecast, kelengkapan periode WIB, job trainer, cuaca per kota, outcome prediksi, dan kegagalan Telegram. Grafik trafik mengecualikan `/metrics` dan `/health`; p95 bisa kosong saat tidak ada request aplikasi. Lihat [Prometheus Targets](http://127.0.0.1:9090/targets) untuk detail setiap target. Evaluasi alert dan notifikasi Telegram tetap ditangani Prometheus dan Alertmanager, bukan Grafana.

### Notifikasi Telegram (opsional)

1. Buat bot melalui `@BotFather` atau gunakan bot yang sudah ada. Untuk chat pribadi, buka chat bot dan kirim `/start`. Untuk grup, tambahkan bot, pastikan bot boleh mengirim pesan, lalu kirim perintah yang ditujukan ke bot, misalnya `/start@nama_bot`. Ambil nilai `message.chat.id` dari metode `getUpdates` pada [Telegram Bot API](https://core.telegram.org/bots/api#getupdates). Jangan tempel token di chat atau URL browser.
2. Dari root proyek, siapkan konfigurasi lokal berikut (folder `secrets/` diabaikan Git):

   ```powershell
   New-Item -ItemType Directory -Force -Path 'secrets/alertmanager'
   Copy-Item 'deploy/single-node/monitoring/alertmanager/telegram.example.yml' 'secrets/alertmanager/config.yml'
   ```

3. Ganti `chat_id` di `secrets/alertmanager/config.yml` dengan angka tujuan yang benar, termasuk tanda minus bila ada. Isi `secrets/alertmanager/telegram-bot-token` dengan token saja, dalam UTF-8 tanpa BOM. Jangan pakai tanda kutip dan jangan masukkan token ke command line atau Git.
4. Tambahkan `ALERTMANAGER_CONFIG_DIR=../../secrets/alertmanager` ke `.env` (jalur relatif terhadap `deploy/single-node/`). Jalankan dari root proyek dengan `$stack` seperti di bagian awal:

   ```powershell
   docker compose @stack --profile monitoring run --rm --no-deps --entrypoint /bin/amtool alertmanager check-config /etc/alertmanager/config.yml
   docker compose @stack --profile monitoring up -d --no-deps --force-recreate alertmanager
   ```

   Alertmanager tidak membuka port ke host. Jika Prometheus sudah berjalan sebelum konfigurasi integrasi ditambahkan, muat ulang konfigurasinya dengan `docker compose @stack --profile monitoring kill -s HUP prometheus`. Jika belum berjalan, jalankan perintah monitoring di atas.
5. Uji pengiriman tanpa mematikan layanan. Gunakan nama alert unik agar pengulangan tes tidak terkena deduplikasi:

   ```powershell
   $testName = 'TelegramSmokeTest_' + [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
   $end = [DateTime]::UtcNow.AddMinutes(2).ToString('yyyy-MM-ddTHH:mm:ssZ')
   docker compose @stack --profile monitoring exec -T alertmanager /bin/amtool --alertmanager.url=http://127.0.0.1:9093 alert add "alertname=$testName" --annotation='summary=Tes notifikasi Telegram' --end=$end
   ```

   Notifikasi aktif seharusnya masuk setelah `group_wait` (15 detik); pesan pulih dapat menyusul pada interval pengiriman berikutnya (hingga sekitar 5 menit setelah tes berakhir). Tes ini menguji Alertmanager ke Telegram, bukan evaluasi aturan Prometheus. Jika pesan tidak masuk, periksa `docker compose @stack --profile monitoring logs --tail 50 alertmanager` secara lokal. Redaksi token sebelum membagikan log. Untuk kembali ke mode lokal, hapus `ALERTMANAGER_CONFIG_DIR` dari `.env` lalu buat ulang Alertmanager dengan perintah di langkah 4.

### Uji ablation model per jam dengan cuaca

```powershell
docker compose @stack build trainer
docker compose @stack run --rm -e OMP_NUM_THREADS=2 trainer python -m app.weather_train
```

Trainer membandingkan baseline dan seluruh kombinasi suhu, kelembapan, serta curah hujan pada baris yang sama. Fitur cuaca memakai agregat regional 12 kota dari tepat 24 jam sebelum jam target UTC dengan cakupan bobot minimum 80%. Pemenang dipilih dari MAE validasi; hasil validasi dan tes semua kandidat dicatat di eksperimen MLflow `demand_forecasting_hourly_weather`. Ini evaluasi retrospektif: Gold tidak menyimpan waktu kedatangan data cuaca. Tanpa `--promote`, hasil hanya dicatat ke MLflow. Promosi dibatasi ke kandidat suhu dan/atau kelembapan; definisi curah hujan live belum setara dengan data historis per jam.

Biarkan `WEATHER_MODEL_ENABLED=false` jika tidak ada kandidat yang lolos. Jika alias tersedia, nyalakan `weather-stream` (langkah di atas), set `WEATHER_MODEL_ENABLED=true`, lalu jalankan:

```powershell
docker compose @stack up -d --no-deps --build inference-api dashboard consumer
Invoke-RestMethod 'http://127.0.0.1:8000/health'
```

Pastikan forwarding consumer sudah aktif sesuai langkah 5. Prediksi cuaca baru bisa memakai jam Bronze yang sudah terkumpul (minimal menunggu sampai jam sumber yang dibutuhkan tersedia). Untuk replay, hanya objek yang sudah tersimpan saat event listrik yang boleh dipakai. Jika belum ada suhu yang memenuhi syarat, inferensi tetap memakai model tanpa cuaca dan mencatat alasannya. Kolom **Cuaca** di **Prediction Stream** menunjukkan model yang dipakai per baris. Untuk kembali ke model biasa, set `WEATHER_MODEL_ENABLED=false` dan buat ulang `inference-api`.
