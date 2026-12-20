# Directory Data Mentah (Electricity Maps Replay & Batch)

Direktori ini menyimpan dataset observasi sistem kelistrikan berbasis format **Electricity Maps**.

---

## 1. File: `batch_raw.json` (Dataset Historis Utama)
- **Ukuran File:** ~84.4 MB
- **Cakupan Waktu:** 43.824 jam observasi (~5 tahun: November 2021 hingga November 2026).
- **Zona Grid:** `ID` (Indonesia Grid).
- **Format:** JSON terstruktur resmi dari Electricity Maps past-range endpoint.
- **Kategori Data yang Tersedia:**
  1. `total-load/past-range`: Estimasi kebutuhan listrik per jam (`value` dalam MW). Electricity Maps menandai seluruh baris historis dengan `isEstimated = true` dan `estimationMethod = GENERAL_PURPOSE_ZONE_MODEL`; ini bukan pengukuran beban aktual.
  2. `electricity-mix/past-range`: Data bauran pembangkit per jam (`coal`, `gas`, `solar`, `hydro`, `geothermal`, `biomass`, `wind`, `oil`, `storage`, `flows`).
  3. `carbon-intensity/past-range`: Data intensitas karbon per jam (gCO2eq/kWh).
  4. `renewable-energy/past-range`: Persentase penetrasi energi terbarukan.
- **Fungsi Utama:**
  - Sumber data mentah untuk **Batch Ingestion (Tugas 4)** ke Bronze Lake di MinIO.
  - Data historis untuk pelatihan model peramalan beban listrik di Laptop 3 (Node C).

---

## 2. File: `sample_electricity_maps.csv` (Baseline & Replay Stream)
- Digunakan sebagai sumber baseline untuk:
  - Pengujian **Historical Replay Engine** pada Streaming Producer (Laptop 1).
  - Validasi **Dead Letter Queue (DLQ)** dan toleransi error pada baris anomali.

### Struktur Kolom:
- `datetime`: Timestamp observasi UTC ISO 8601 (contoh: `2024-01-01T00:00:00Z`).
- `zone`: Kode wilayah/grid zone (`ID` untuk Indonesia).
- `total_load_mw`: Estimasi beban kebutuhan listrik dalam Megawatt (MW), bukan pengukuran aktual. Flag `isEstimated`, `estimationMethod`, dan `source` tersedia pada respons API mentah, tetapi tidak dibawa ke CSV sampel/pipeline saat ini.
- `coal`, `gas`, `solar`, `hydro`, `geothermal`, `biomass`, `wind`, `oil`, `nuclear`, `unknown`: Pembangkitan listrik per jenis bahan bakar dalam Megawatt (MW).
- `hydro_storage`, `battery_storage`: Daya penyimpanan/pengisian dalam MW.
- `net_flow`: Arus listrik antarwilayah dalam MW.

---

## 3. Direktori: `raw/`
- Folder target keluaran (*output staging*) tempat service Batch Ingestion menyimpan partisi JSON hasil ingestion (`data.json` + `manifest.json`) sebelum/jika MinIO Laptop 2 offline.
