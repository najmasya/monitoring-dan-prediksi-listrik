# Event Contract & Event Schema Specification

Dokumen ini mendefinisikan standar **Event Contract dan Event Schema** untuk sistem telemetri dan replay data kelistrikan (*Electricity Maps*) pada platform Apache Kafka / Redpanda. Seluruh data historis yang dikirim secara bertahap dilabeli secara eksplisit sebagai data **`replay`** (atau `simulated_stream`), bukan data *live telemetry*.

---

## 1. Top-Level Event Envelope

Setiap event yang diproduksi ke broker **wajib** mengikuti struktur amplop (*envelope*) standar yang terdiri dari 6 field wajib, penanda jenis stream, serta objek payload data spesifik topic.

### 1.1 Spesifikasi Field Amplop

| Field | Tipe | Wajib | Keterangan & Aturan |
|---|---|---|---|
| `event_id` | `string` | Ya | Identitas unik dan deterministik event, format: `{topic}:{zone}:{event_time_utc}` (misal: `demand:ID:2024-01-01T00-00-00Z`). |
| `event_time` | `timestamp` (ISO 8601 UTC) | Ya | Waktu observasi data mentah dari *Electricity Maps*. Format: `YYYY-MM-DDTHH:MM:SSZ`. |
| `ingest_time` | `timestamp` (ISO 8601 UTC) | Ya | Waktu saat producer memproses dan memvalidasi event untuk dikirim ke broker. |
| `payload_version` | `string` | Ya | Versi kontrak skema (misal: `"1.0.0"`). Pola: SemVer `^[0-9]+\.[0-9]+\.[0-9]+$`. |
| `source` | `string` | Ya | Identitas sumber data (`"electricity_maps_replay"`). |
| `partition_key` | `string` | Ya | Kunci partisi Kafka berbasis `zone` (misal: `"ID"`). **Wajib dikirimkan juga sebagai Kafka message key bytes (`b"ID"`)**. |
| `stream_type` | `string` | Ya | Label jenis stream: `"replay"` (data historis bertahap), `"simulated_stream"`, atau `"live_telemetry"`. |
| `data` | `object` | Ya | Objek data payload spesifik per topic yang divalidasi skema. |

> [!IMPORTANT]
> **Perbedaan Mendasar `event_time` vs `ingest_time`:**
> - **`event_time`** merepresentasikan **waktu observasi fisik** di mana fenomena kelistrikan terjadi di dunia nyata (berasal dari kolom `datetime` dataset Electricity Maps, misal: `2024-01-01T00:00:00Z`).
> - **`ingest_time`** merepresentasikan **waktu pemrosesan komputasi** saat producer membaca dan memvalidasi baris data tersebut untuk dikirim ke Kafka (misal: `2026-11-16T10:15:30.123456Z`).
> - Kedua timestamp ini **tidak boleh disamakan**, agar downstream consumer, data lake MinIO, dan query analitis dapat membedakan lag pemrosesan serta urutan kejadian fisik.

---

## 2. Topic & Struktur Payload

Sistem mendefinisikan 4 topic utama:

```
[ Electricity Maps Dataset ]
            │
    (Replay Producer)
            │
            ├───► topic: demand             (Total beban / load MW)
            ├───► topic: generation         (Ringkasan pembangkitan & status parsial)
            ├───► topic: fuel_generation    (Rincian per sumber energi + storage/flows)
            └───► topic: dlq                (Event gagal validasi/kirim)
```

### 2.1 Topic `demand`
Menyimpan informasi estimasi kebutuhan/beban listrik dari Electricity Maps (`isEstimated=true`), bukan pengukuran aktual.

* **Kafka Topic**: `demand`
* **Message Key**: Nilai `zone` (misal: `b"ID"`)
* **Unit**: Megawatts (`MW`). **Jangan dikonversi menjadi MWh di layer streaming**.
* **Payload `data`**:
  ```json
  {
    "datetime": "2024-01-01T00:00:00Z",
    "zone": "ID",
    "total_load_mw": 24500.0,
    "unit": "MW"
  }
  ```

### 2.2 Topic `generation`
Menyimpan ringkasan total pembangkitan listrik dan status kelengkapan data.

* **Kafka Topic**: `generation`
* **Message Key**: Nilai `zone` (misal: `b"ID"`)
* **Unit**: Megawatts (`MW`).
* **Aturan Perhitungan**:
  - Dihitung dari penjumlahan sumber pembangkitan aktif (`coal`, `gas`, `solar`, `hydro`, `geothermal`, `biomass`, `wind`, `oil`, `nuclear`, `unknown`).
  - **Storage charge/discharge dan import/export flows TIDAK boleh dijumlahkan ke dalam fuel generation**.
  - Jika ada sumber yang bernilai `null`, tandai **`is_partial: true`** dan dokumentasikan metodenya (`"sum_of_available_fuel_generation_excluding_storage_and_flows_partial"`).
  - Jika seluruh sumber bernilai `null`, `total_generation_mw` tetap bernilai `null`.
* **Payload `data`**:
  ```json
  {
    "datetime": "2024-01-01T00:00:00Z",
    "zone": "ID",
    "total_generation_mw": 25070.0,
    "is_partial": true,
    "available_sources": ["coal", "gas", "solar", "hydro", "geothermal", "biomass", "wind", "oil"],
    "unavailable_sources": ["nuclear", "unknown"],
    "calculation_method": "sum_of_available_fuel_generation_excluding_storage_and_flows_partial",
    "unit": "MW"
  }
  ```

### 2.3 Topic `fuel_generation`
Menyimpan rincian pembangkitan per jenis bahan bakar serta informasi penyimpanan daya dan aliran listrik antarwilayah.

* **Kafka Topic**: `fuel_generation`
* **Message Key**: Nilai `zone` (misal: `b"ID"`)
* **Unit**: Megawatts (`MW`).
* **Aturan Penanganan Null**:
  - Nilai `null` **wajib dipertahankan sebagai `null`**, tidak boleh otomatis diubah menjadi `0` (karena `0 MW` berarti pembangkit ada dan sedang tidak aktif/idle, sedangkan `null` berarti data tidak diobservasi / tidak ada instrumen).
  - Storage dan flows diletakkan pada objek terpisah dari `production`.
* **Payload `data`**:
  ```json
  {
    "datetime": "2024-01-01T00:00:00Z",
    "zone": "ID",
    "unit": "MW",
    "production": {
      "coal": 16500.0,
      "gas": 3800.0,
      "solar": 0.0,
      "hydro": 2900.0,
      "geothermal": 1150.0,
      "biomass": 250.0,
      "wind": 120.0,
      "oil": 350.0,
      "nuclear": null,
      "unknown": null
    },
    "storage": {
      "hydro_storage": 0.0,
      "battery_storage": 0.0
    },
    "flows": {
      "net_flow": 0.0
    }
  }
  ```

### 2.4 Topic `dlq` (Dead Letter Queue)
Menampung seluruh pesan atau baris data yang gagal diproses pada tahap parsing, gagal validasi skema JSON, atau ditolak oleh broker.

* **Kafka Topic**: `dlq`
* **Message Key**: Nilai `zone` jika tersedia, atau `b"UNKNOWN"`
* **Payload `data`**:
  ```json
  {
    "original_record": {
      "datetime": "INVALID_ROW_CORRUPT_TIMESTAMP",
      "zone": "ID",
      "total_load_mw": "INVALID_LOAD"
    },
    "error": "Format datetime tidak valid: 'INVALID_ROW_CORRUPT_TIMESTAMP'",
    "failed_stage": "parse_datetime",
    "event_time": null,
    "ingest_time": "2026-11-16T10:15:30.123456Z",
    "source": "electricity_maps_replay",
    "target_topic": "demand"
  }
  ```

---

## 3. JSON Schema Validation

Validasi skema otomatis dilakukan pada setiap event sebelum diproduksi ke broker menggunakan Draft-07 JSON Schema yang terletak di folder `schemas/`:

* `schemas/envelope.json`: Validasi top-level event envelope.
* `schemas/demand.json`: Validasi payload topic `demand`.
* `schemas/generation.json`: Validasi payload topic `generation`.
* `schemas/fuel_generation.json`: Validasi payload topic `fuel_generation`.
* `schemas/dlq.json`: Validasi payload topic `dlq`.

---

## 4. Contoh Pesan Utuh Terkirim (Full Kafka Message)

Berikut adalah contoh pesan utuh yang terkirim ke topic `demand`:

```json
{
  "event_id": "demand:ID:2024-01-01T00-00-00Z",
  "event_time": "2024-01-01T00:00:00Z",
  "ingest_time": "2026-11-16T10:15:30.123456Z",
  "payload_version": "1.0.0",
  "source": "electricity_maps_replay",
  "partition_key": "ID",
  "stream_type": "replay",
  "data": {
    "datetime": "2024-01-01T00:00:00Z",
    "zone": "ID",
    "total_load_mw": 24500.0,
    "unit": "MW"
  }
}
```
**Kafka Message Key:** `ID` (bytes: `b"ID"`).
