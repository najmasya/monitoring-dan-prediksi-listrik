# Keputusan Sumber dan Ruang Lingkup Data (Data Scope Decision)

Dokumen ini merupakan deliverable resmi untuk **Tugas: Finalisasi Sumber dan Ruang Lingkup Data** pada **Laptop 1 (Node A: Ingestion)** dalam sistem terdistribusi *Renewable Energy and Electricity Demand Intelligence*.

---

## 1. Ringkasan Eksekutif & Sumber Data

Berdasarkan kesepakatan arsitektur dan ketersediaan data di repositori:
- **Penyedia Sumber Data:** **Electricity Maps** format.
- **Identitas Wilayah / Balancing Authority (BA):** **Zone `ID` (Indonesia Grid)**.
- **Dataset Primer:** Telemetri dan observasi historis kelistrikan per jam (*hourly*).
- **Peran Laptop 1:** Mengambil data mentah, membungkusnya ke dalam amplop kontrak data, dan mendistribusikannya via:
  1. **Batch Ingestion:** Menyimpan file mentah ke Bronze Lake di MinIO (Laptop 2) beserta metadata (`batch_id`, `checksum`, `row_count`, `ingest_time`).
  2. **Streaming Ingestion:** Memproduksi event bertahap (*replay/simulated stream*) ke Kafka Broker, lalu mendistribusikannya ke Bronze MinIO (Laptop 2) dan Inference API (Laptop 4).

---

## 2. Keputusan 7 Elemen Ruang Lingkup Data

### 2.1 Balancing Authority (BA) / Grid Zone
* **Identitas Resmi:** **`ID`** (Indonesia Grid).
* **Fungsi Sistem:**
  * Menjadi padanan *respondent* / Balancing Authority code.
  * Berfungsi sebagai **Kafka Message Key** (`b"ID"`) untuk memastikan *partition ordering* yang konsisten.
  * Berfungsi sebagai partition key pada penyimpanan Bronze/Silver Data Lake di MinIO.

### 2.2 Dataset Demand (Kebutuhan Listrik)
* **Kolom Sumber:** `total_load_mw`
* **Definisi:** Estimasi total daya listrik yang dikonsumsi oleh jaringan/sistem pada jam observasi, bukan hasil pengukuran meter aktual. Endpoint Electricity Maps `total-load/past-range` mengembalikan `isEstimated`, `estimationMethod`, dan `source`; pada dataset ini seluruh baris historis memiliki `isEstimated = true` dengan `estimationMethod = GENERAL_PURPOSE_ZONE_MODEL`.
* **Tipe Data:** `Float` (Megawatts).
* **Peran Downstream:** Target variabel utama (label) untuk model peramalan (*forecasting*) yang dilatih oleh Laptop 3 (Node C) dan diprediksi secara real-time oleh Laptop 4 (Node D). Metrik akurasi model dihitung terhadap nilai estimasi ini, bukan terhadap beban aktual yang diukur.

### 2.3 Dataset Net Generation (Total Pembangkitan)
* **Definisi:** Ringkasan total daya listrik yang dibangkitkan dari seluruh sumber aktif.
* **Aturan Kalkulasi:**
  $$\text{total\_generation\_mw} = \sum (\text{coal} + \text{gas} + \text{solar} + \text{hydro} + \text{geothermal} + \text{biomass} + \text{wind} + \text{oil})$$
* **Batasan & Aturan Ketat:**
  1. Sumber penyimpanan (*storage charge/discharge*: `hydro_storage`, `battery_storage`) dan aliran transfer lintas wilayah (`net_flow`) **DILARANG** dimasukkan ke dalam total pembangkitan.
  2. **Penanganan Parsial:** Jika ada salah satu pembangkit bernilai `null` (tidak terobservasi), total tetap dihitung dari pembangkit yang tersedia dan ditandai dengan flag:
     * `is_partial: true`
     * `calculation_method: "sum_of_available_fuel_generation_excluding_storage_and_flows_partial"`
  3. Jika seluruh sumber bahan bakar bernilai `null`, maka `total_generation_mw` bernilai `null`.

### 2.4 Dataset Fuel Generation (Bauran Energi / Generation Mix)
* **Pembangkitan Aktif (10 Sumber):**
  * `coal`, `gas`, `solar`, `hydro`, `geothermal`, `biomass`, `wind`, `oil`, `nuclear`, `unknown`.
* **Aturan Kritis Nilai `null` vs `0.0`:**
  * **`0.0 MW`:** Pembangkit terpasang pada grid namun dalam keadaan tidak aktif/tidak berproduksi (contoh: `solar = 0.0` pada malam hari).
  * **`null`:** Tidak ada instrumen observasi atau teknologi tersebut tidak ada pada grid (contoh: `nuclear = null` untuk grid ID).
  * **Aturan Ingestion:** Nilai `null` **wajib dipertahankan sebagai `null`** dan tidak boleh diubah paksa menjadi `0.0` di layer Ingestion.
* **Storage & Flows:**
  * Dikelompokkan terpisah di luar objek `production`:
    * Storage: `hydro_storage`, `battery_storage`.
    * Flows: `net_flow`.

### 2.5 Periode & Frekuensi Data
* **Frekuensi:** **Hourly (1 jam per observasi)**.
* **Data Sampel / Baseline:**
  * File referensi: `data/sample_electricity_maps.csv`.
  * Rentang: `2024-01-01T00:00:00Z` sampai `2024-01-01T12:00:00Z` (13 observasi reguler + 1 baris anomali untuk uji keandalan parser & DLQ).
* **Mekanisme Distribusi:**
  * *Historical Batch:* Seluruh baris di-ingest sekaligus ke Bronze Lake.
  * *Stream Replay:* Baris data dipompa ke broker satu per satu dengan delay configurable (misal 1 baris/detik) untuk mensimulasikan aliran telemetri real-time.

### 2.6 Unit Pengukuran
* **Unit Standar:** **Megawatts (`MW`)**.
* **Ketentuan:**
  * Seluruh metrik numerik (`total_load_mw`, `coal`, `solar`, dll.) dinyatakan dalam satuan laju daya **MW**, bukan energi kumulatif **MWh**.
  * Dilarang melakukan konversi unit skala (seperti ke kW atau GW) pada tahap Ingestion agar skema data tetap seragam dan kompatibel dengan downstream consumers.

### 2.7 Timezone & Aturan Timestamp
* **Format Kanonikal:** **UTC ISO 8601** (`YYYY-MM-DDTHH:MM:SSZ`), contoh: `2024-01-01T00:00:00Z`.
* **Pemisahan Tegas Dua Timestamp:**
  1. **`event_time`:** Timestamp observasi fisik saat konsumsi/pembangkitan listrik terjadi di dunia nyata (diambil dari kolom `datetime`).
  2. **`ingest_time`:** Timestamp komputasi saat producer/ingestion worker di Laptop 1 memproses dan memvalidasi baris data tersebut.
  3. Keduanya **tidak boleh disamakan** agar downstream dapat mengukur lag pemrosesan (*data freshness*), mendeteksi *late events*, dan melakukan *watermarking*.

---

## 3. Kamus Data Mentah (Data Dictionary)

Tabel berikut mendefinisikan seluruh kolom yang terdapat pada file `data/sample_electricity_maps.csv`:

| Nama Kolom | Tipe Data | Unit | Nullable | Domain Topic | Keterangan |
|---|---|---|---|---|---|
| `datetime` | `String` (ISO 8601) | - | Tidak | All (`event_time`) | Waktu observasi jaringan (UTC). |
| `zone` | `String` | - | Tidak | All (`partition_key`) | Kode wilayah (`ID`). |
| `total_load_mw` | `Float` | MW | Ya | `demand` | Estimasi total beban kebutuhan listrik (Electricity Maps, `isEstimated=true`). |
| `coal` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga uap / batubara. |
| `gas` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga gas. |
| `solar` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga surya. |
| `hydro` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga air. |
| `geothermal` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga panas bumi. |
| `biomass` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga biomassa. |
| `wind` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga bayu / angin. |
| `oil` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga diesel / minyak. |
| `nuclear` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit listrik tenaga nuklir (`null` di ID). |
| `unknown` | `Float` | MW | Ya | `fuel_generation`, `generation` | Pembangkit dari sumber tak teridentifikasi. |
| `hydro_storage` | `Float` | MW | Ya | `fuel_generation` (storage) | Daya penyimpanan/pompa hidro. |
| `battery_storage` | `Float` | MW | Ya | `fuel_generation` (storage) | Daya penyimpanan sistem baterai (BESS). |
| `net_flow` | `Float` | MW | Ya | `fuel_generation` (flows) | Net impor/ekspor aliran daya antarwilayah. |

---

## 4. Kesepakatan Kontrak Lintas Node (Antar Laptop)

Sebagai acuan kolaborasi 4 laptop:

1. **Untuk Laptop 2 (Node B - Medallion Lake & Orkestrasi):**
   * Data mentah Bronze yang masuk dari Laptop 1 akan dikelompokkan per prefix:
     * Batch: `s3://lake/bronze/electricity_maps/batch/run={batch_id}/` (disertai `manifest.json` berisi `checksum` SHA-256 dan `row_count`).
     * Stream: `s3://lake/bronze/electricity_maps/stream/{topic}/year={YYYY}/month={MM}/`.
   * Seluruh nilai numerik masih murni dalam satuan **MW** (konversi ke agregasi harian/MWh dilakukan pada transformasi Silver/Gold).

2. **Untuk Laptop 3 (Node C - Machine Learning Trainer):**
   * Fitur target (*Y*): `total_load_mw` dari topic/tabel `demand` (nilai estimasi Electricity Maps).
   * Fitur input (*X*): Komposisi bauran pembangkitan (`solar`, `hydro`, `gas`, `coal`, dll.) serta lag waktu berbasis `datetime`.
   * Evaluasi weekly memakai rolling-origin: 4 fold × 16 minggu pada 85% pre-test, model final di-refit pada seluruh pre-test, lalu diuji sekali pada 15% test holdout. Jumlah fold otomatis dikurangi jika data pendek.
   * Perbandingan dengan champion hanya memakai fold validasi yang seluruhnya jatuh setelah `train_end` champion. Jika tidak ada fold seperti itu, perbandingan memakai seluruh fold dan ditandai `champion_val_overlap_risk=true`.

3. **Untuk Laptop 4 (Node D - Serving & Inference API):**
   * Consumer di Laptop 1 akan menembak `POST http://${NODE_D_TS_IP}:8000/predict` setiap kali event `demand` yang valid diterima.
   * Format payload request menggunakan `event_id` unik: `{topic}:{zone}:{event_time_utc}`.

---

## 5. Provenance & Limitasi Data Target

- Seluruh baris `total_load/past-range` yang dipakai sebagai target training adalah **estimasi** (`isEstimated = true`, `estimationMethod = GENERAL_PURPOSE_ZONE_MODEL`), bukan pengukuran beban aktual.
- Flag provenance tersebut belum dibawa melewati pipeline Bronze/Silver/Gold; skema demand saat ini hanya membawa nilai target. Karena itu provenance dicatat di dokumentasi dan ditandai di MLflow run/model version (`target_is_estimated`, `target_source`, `target_estimation_method`).
- Metrik MAE/RMSE/MAPE model adalah akurasi terhadap estimasi Electricity Maps. Angka tersebut tidak boleh diklaim sebagai akurasi terhadap beban listrik terukur.
- Jika pipeline nanti meneruskan `isEstimated`, tag MLflow sebaiknya dihitung dari data, bukan dari konstanta kode.

---

## 6. Backtest Lokal Weekly (6 Desember 2026)

Backtest memakai `data/batch_raw.json`: 262 minggu mentah, 208 minggu setelah fitur lag, split
145/31/32 minggu, dan 4 fold rolling-origin (16 minggu validasi per fold). Angka adalah MAE dalam MW
terhadap target estimasi, bukan beban aktual.

| Model | Single val MAE | Rolling val MAE | Single test MAE | Rolling test MAE |
|---|---:|---:|---:|---:|
| HistGradientBoosting | 587,41 | 753,86 | 1191,81 | 1307,20 |
| RandomForest | 691,84 | 845,90 | 1273,61 | 1251,32 |
| GradientBoosting | **520,37** | **705,01** | **1113,19** | **1156,49** |
| Baseline persistence | 1005,56 | 1005,56 | - | - |

GradientBoosting tetap peringkat pertama pada single split maupun rolling-origin, sehingga keputusan
seleksi tidak berubah. MAE test jauh lebih tinggi dari MAE validasi; ini menunjukkan distribusi test
berbeda dan angka test tidak boleh diklaim sebagai akurasi beban aktual.

---

> **Status Keputusan:** **FINAL & DISEPAKATI** untuk implementasi Ingestion Laptop 1.
