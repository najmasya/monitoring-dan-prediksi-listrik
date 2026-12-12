# Integrasi Cuaca Open-Meteo Multi-Lokasi (13 Kota Indonesia): Stream & Historis

Dokumentasi lengkap rencana pengambilan data cuaca **Open-Meteo** (baik **real-time stream** maupun **batch historis**) untuk **13 kota perwakilan wilayah Indonesia**, beserta dasar metodologi pembobotan berbasis data resmi **BPS 2024**, dan panduan menjalankan seluruh stack pada **1 laptop** (`docker-compose.yml`).

---

## 1. Tujuan Integrasi Open-Meteo + Electricity Maps

Data kelistrikan dari **Electricity Maps** pada sistem ini hanya tersedia pada agregasi tunggal nasional (**`zone = ID`**, Indonesia Grid) dengan resolusi per jam (*hourly*). Penambahan data cuaca Open-Meteo ditujukan untuk tiga hal utama:

1. **Monitoring Kondisi Lingkungan Real-Time**: menampilkan suhu udara (`temperature_2m`, `apparent_temperature`), intensitas cahaya matahari (`shortwave_radiation`, `solar_potential`), dan kecepatan angin (`wind_speed_10m`, `wind_potential`) di Indonesia secara berkala.
2. **Prediksi Dampak Cuaca ke Beban Listrik (`demand_mwh`)**: melatih model Machine Learning menggunakan gabungan data historis beban listrik (*batch*) dan data cuaca historis yang rentang waktunya sejajar.
3. **Peringatan Dini (*Early Warning*)**: mendeteksi potensi lonjakan beban listrik lebih awal ketika suhu panas terdeteksi di pusat-pusat konsumsi utama sebelum data aktualnya tercatat di Electricity Maps.

---

## 2. Metodologi Pengambilan Sampel & Pembobotan (BPS 2024)

### 2.1 Mengapa Memakai Data *Listrik yang Didistribusikan*, Bukan *Dibangkitkan*?
Open-Meteo tidak menyediakan endpoint agregat satu negara (`country=Indonesia`), melainkan berbasis titik koordinat (`latitude`, `longitude`). Untuk menggabungkan cuaca berbagai wilayah ke dalam satu nilai nasional (`zone = ID`), bobot tiap wilayah diambil dari tabel **BPS 2024: *Listrik yang Didistribusikan Menurut Provinsi (GWh)*** dengan total nasional **306.219,42 GWh** (`sum_weights = 1.0000`).

Data **distribusi** dipilih dibandingkan data **pembangkitan** karena:
- **Pembangkitan** mencerminkan lokasi berdirinya pembangkit (misalnya Jawa Tengah `71.068 GWh` dan Banten `53.290 GWh` tinggi karena banyak PLTU besar yang listriknya diekspor lewat jaringan transmisi ke provinsi lain).
- **Distribusi** mencerminkan **konsumsi aktual pelanggan** (rumah tangga, komersial, industri). Karena target prediksi model adalah **beban listrik (`demand_mwh`)**, suhu panas di wilayah pelanggan berada-lah yang memicu pemakaian pendingin ruangan (AC) dan menaikkan beban nasional.

### 2.2 Alasan Desain *Stratified Purposive Sampling* (13 Kota)

| Wilayah | Total Distribusi BPS 2024 (GWh) | Pangsa Nasional | Jumlah Titik | Alasan Pemilihan |
|---|---:|---:|---:|---|
| **Jawa & Bali–Nusra** | 218.435,39 | **71,33%** | **5 kota** | Menyerap >71% konsumsi listrik nasional; kesalahan pembacaan cuaca di Jawa paling memengaruhi error model `ID`. |
| **Sumatra** | 52.217,74 | **17,05%** | **2 kota** | Membentang memanjang dari utara ke selatan; diwakili 2 kutub iklim (utara & selatan). |
| **Kalimantan** | 15.725,78 | **5,14%** | **2 kota** | Pangsa ~5%; cukup 2 titik berseberangan (sisi barat WIB & sisi timur WITA). |
| **Sulawesi** | 15.657,26 | **5,12%** | **2 kota** | Pangsa ~5%; cukup 2 titik berseberangan (ujung selatan & ujung utara). |
| **Maluku & Papua** | 4.183,25 | **1,36%** | **2 kota** | Tetap dipisah antara Kepulauan Maluku & Daratan Papua agar monitoring mencakup seluruh zona waktu (WIB, WITA, WIT). |
| **Total Indonesia** | **306.219,42** | **100,00%** | **13 kota** | Seimbang secara spasial, akurat untuk `zone = ID`, dan ringan untuk 1 laptop. |

Secara khusus di Pulau Jawa:
- **Jakarta (DKI Jakarta & Banten — 21,74%)** dan **Bandung (Jawa Barat — 20,13%)** **dipisah berdiri sendiri**. Jawa Barat merupakan provinsi dengan konsumsi listrik terbesar di Indonesia (`61.637,47 GWh`) dan didominasi dataran tinggi yang pola suhu serta tutupan awannya berbeda dengan pesisir utara Jakarta–Banten.
- **Semarang (Jateng & DIY — 11,20%)** dan **Surabaya (Jatim — 14,47%)** melengkapi koridor tengah dan timur Jawa.
- **Luar Jawa** dibatasi **2 perwakilan per pulau besar** berdasarkan prinsip *diminishing returns*: memecah pulau berbeban ~1–5% menjadi puluhan titik hanya menghasilkan bobot mikroskopis (`< 0,5%`) yang nyaris tidak mengubah nilai agregat nasional, sementara memperbesar volume pesan Kafka dan penyimpanan database.

### 2.3 Tabel Lengkap 13 Kota & Bobot BPS 2024

| No | ID Kota | Kota | Wilayah | Provinsi yang Diwakili | Koordinat (`lat, lon`) | Distribusi BPS 2024 (GWh) | Bobot |
|---:|---|---|---|---|---|---:|---:|
| 1 | `jakarta` | Jakarta | Jawa & Bali | DKI Jakarta, Banten | `-6.2088, 106.8456` | 66.594,84 | `0.2174` |
| 2 | `bandung` | Bandung | Jawa & Bali | Jawa Barat | `-6.9175, 107.6191` | 61.637,47 | `0.2013` |
| 3 | `surabaya` | Surabaya | Jawa & Bali | Jawa Timur | `-7.2575, 112.7521` | 44.311,84 | `0.1447` |
| 4 | `semarang` | Semarang | Jawa & Bali | Jawa Tengah, DI Yogyakarta | `-6.9667, 110.4167` | 34.282,61 | `0.1120` |
| 5 | `denpasar` | Denpasar | Jawa & Bali | Bali, NTB, NTT | `-8.6705, 115.2126` | 11.608,63 | `0.0379` |
| 6 | `medan` | Medan | Sumatra | Aceh, Sumut, Sumbar, Riau, Kep. Riau | `3.5952, 98.6722` | 34.366,27 | `0.1122` |
| 7 | `palembang` | Palembang | Sumatra | Jambi, Sumsel, Bengkulu, Lampung, Babel | `-2.9761, 104.7754` | 17.851,47 | `0.0583` |
| 8 | `balikpapan` | Balikpapan | Kalimantan | Kalsel, Kaltim, Kaltara | `-1.2379, 116.8529` | 10.187,15 | `0.0333` |
| 9 | `pontianak` | Pontianak | Kalimantan | Kalbar, Kalteng | `-0.0263, 109.3425` | 5.538,63 | `0.0181` |
| 10 | `makassar` | Makassar | Sulawesi | Sulsel, Sultra, Sulbar | `-5.1477, 119.4327` | 10.917,52 | `0.0357` |
| 11 | `manado` | Manado | Sulawesi | Sulut, Sulteng, Gorontalo | `1.4748, 124.8421` | 4.739,74 | `0.0155` |
| 12 | `ambon` | Ambon | Maluku & Papua | Maluku, Maluku Utara | `-3.6954, 128.1814` | 2.026,72 | `0.0066` |
| 13 | `jayapura` | Jayapura | Maluku & Papua | Papua, Papua Barat (dan pemekaran) | `-2.5916, 140.6690` | 2.156,53 | `0.0070` |
| | | | | **Total Indonesia** | | **306.219,42** | **1.0000** |

---

## 3. Arsitektur Pengambilan Data

```
                     ┌─────────────────────────────────────────┐
                     │             Open-Meteo API              │
                     │   /v1/forecast  &  /v1/archive (UTC)    │
                     └─────────┬───────────────────┬───────────┘
                               │                   │
         ┌─────────────────────▼───┐       ┌───────▼─────────────────────┐
         │  Stream (60s interval)  │       │   Batch Historis (Hourly)   │
         │ multilocation_producer  │       │     weather_history.py      │
         │ (1 multi-coord request) │       │ (auto-match tanggal listrik)│
         └─────────────┬───────────┘       └──────────────┬──────────────┘
                       │                                  │
           ┌───────────▼───────────┐                      │
           │     Kafka Topics      │                      │
           │ - weather.<kota> (13) │                      │
           │ - national_summary    │                      │
           └───────────────────────┘                      │
                                                          ▼
                                       ┌─────────────────────────────────┐
                                       │  MinIO Bronze & Lokal Parquet   │
                                       │ bronze/open_meteo/batch/*.parquet│
                                       │   (1 seri nasional zone="ID")   │
                                       └─────────────────────────────────┘
```

### 3.1 Rencana Stream (Real-Time)
- **Implementasi**: `services/producer/app/multilocation_producer.py` & `services/producer/app/multilocation_runner.py`
- **Endpoint**: `https://api.open-meteo.com/v1/forecast`
- **Mekanisme Efisien**: mengambil semua 13 koordinat dalam **1 HTTP request** (*multi-coordinate batching*, dengan fallback paralel per kota jika gagal) setiap **60 detik** (`WEATHER_POLL_INTERVAL=60`). Total hanya `1.440` request/hari — aman dari batas gratis Open-Meteo (`~10.000` call/hari).
- **Output Kafka**:
  - Per kota: `weather.<kota>` (contoh: `weather.jakarta`, `weather.bandung`, dst.) untuk kebutuhan monitoring per wilayah.
  - Agregat nasional: `national_summary` (`partition_key = "ID"`) berisi rata-rata tertimbang seluruh 13 kota.

### 3.2 Rencana Batch / Historis (Sejajar Data Listrik)
- **Implementasi**: `services/batch_ingest/app/weather_history.py` & terintegrasi di `services/batch_ingest/app/main.py`
- **Endpoint**: `https://archive-api.open-meteo.com/v1/archive` (timezone `UTC`, resolusi `hourly`)
- **Sinkronisasi Rentang Waktu**: fungsi `extract_electricity_date_range(...)` otomatis membaca tanggal awal dan akhir data historis Electricity Maps (misalnya `2021-11-09` s/d `2026-11-09`), lalu menarik data cuaca historis dengan rentang yang sama persis.
- **Ketahanan API**: dipecah per chunk **365 hari**, disertai jeda antar-chunk dan *exponential backoff retry* otomatis bila mendapat respons `429 Too Many Requests`.
- **Output Storage**: diagregasi menjadi **1 seri per jam nasional (`zone = "ID"`)** dan disimpan sebagai Parquet terkompresi Snappy ke:
  - MinIO: `s3://lake/bronze/open_meteo/batch/{batch_id}_weather_hourly.parquet`
  - Fallback lokal: `data/raw/open_meteo/{batch_id}_weather_hourly.parquet`
- **Isolasi Pipeline Silver**: `airflow/dags/utils/silver.py` membaca khusus prefix `bronze/electricity_maps/` agar file Parquet cuaca di `bronze/open_meteo/` tidak tercampur ke tabel Silver kelistrikan.

---

## 4. Metrik & Rumus Agregasi Nasional (`zone = ID`)

Setiap metrik cuaca ($X$) dari 13 kota digabung menggunakan rata-rata tertimbang yang dinormalisasi terhadap total bobot kota yang valid:

$$X_{\text{nasional}} = \frac{\sum_{i=1}^{13} w_i \cdot X_i}{\sum_{i \in \text{valid}} w_i}$$

Variabel yang diambil dan dihitung:
- **Variabel Mentah Open-Meteo**: `temperature_2m` (°C), `apparent_temperature` (°C), `relative_humidity_2m` (%), `shortwave_radiation` (W/m²), `cloud_cover` (%), `wind_speed_10m` (km/h), `precipitation` (mm), `weather_code`, `is_day`.
- **Variabel Turunan**:
  - `weather_factor`: pengali estimasi dampak cuaca terhadap beban (sensitif pada suhu `> 28°C` untuk beban pendingin/AC, kelembapan `> 80%`, tutupan awan, dan curah hujan).
  - `solar_potential`: skala `0.0 – 1.0` berbasis `shortwave_radiation` dan redaman `cloud_cover` saat `is_day = true`.
  - `wind_potential`: skala `0.0 – 1.0` berbasis `wind_speed_10m` (cut-in `12.6 km/h` / `3.5 m/s`, maksimal pada `25 km/h`).

---

## 5. Cara Menjalankan (Setup 1 Laptop)

Seluruh stack (ex-Node A, B, C, dan D) kini telah disatukan ke dalam **1 file Compose** di root repositori (`docker-compose.yml`) dengan jaringan internal tunggal `energy-intel` (tanpa Tailscale IP).

### 5.1 Menyalakan Seluruh Sistem
```powershell
# Jalankan semua service (Kafka, Producer, Consumer, MinIO, Airflow, MLflow, Trainer, Serving, Dashboard)
docker compose --env-file .env up -d --build
```
Atau via `Makefile`:
```bash
make up
make ps
```

### 5.2 Menjalankan Scraping Batch Historis (Listrik + Cuaca 13 Kota)
```powershell
# Menarik batch listrik + otomatis menarik historis Open-Meteo pada rentang tanggal yang sama
python -m services.batch_ingest.app.main --run --dataset all

# Atau hanya menarik data historis cuaca secara terpisah:
python -m services.batch_ingest.app.main --run --dataset weather --start 2021-11-09 --end 2026-11-09
```

### 5.3 Endpoint Lokal (1 Laptop)
- **Dashboard Streamlit**: `http://127.0.0.1:8501`
- **Airflow Web UI**: `http://127.0.0.1:8080`
- **MLflow Tracking UI**: `http://127.0.0.1:5000`
- **MinIO Console**: `http://127.0.0.1:9001`
- **Serving API**: `http://127.0.0.1:8001/docs`
- **Inference API**: `http://127.0.0.1:8000/docs`
- **Batch Ingest API**: `http://127.0.0.1:8081/docs`
