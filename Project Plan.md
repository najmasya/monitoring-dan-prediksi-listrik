# **Project Plan: Renewable Energy & Electricity Demand Intelligence**

*End-to-End Advanced Data Platform Engineering*

**Acuan:** TBP Advanced Data Platform Engineering  
**Durasi:** 4 minggu (target utama), dengan opsi kompresi 3 minggu  
**Mode deployment:** Lokal / on-premise menggunakan Docker Compose  
**Use case:** Pemantauan demand dan generation listrik, analisis renewable contribution, serta prediksi demand satu jam ke depan.

## **1\. Ringkasan Proyek**

Proyek ini membangun platform data energi terintegrasi untuk mengumpulkan, menyimpan, memvalidasi, memproses, dan menyajikan data permintaan serta produksi listrik. Platform menggabungkan jalur batch dan stream, menerapkan arsitektur medallion (Bronze, Silver, Gold), menyediakan analytical mart dan API, serta mengintegrasikan model Machine Learning untuk memprediksi kebutuhan listrik satu jam berikutnya.

Platform juga dilengkapi deployment container lokal, data quality gate, metadata dan lineage, monitoring, logging, alerting, kontrol akses, backup/restore, automated testing, dan benchmark.

**Problem statement:**

*Bagaimana membangun platform data lokal yang mampu mengintegrasikan data historis dan event listrik secara andal, mendeteksi masalah kualitas maupun keterlambatan data, menyajikan indikator operasional energi, dan menghasilkan prediksi kebutuhan listrik satu jam ke depan untuk mendukung analisis perencanaan energi?*

### **1.1 Tujuan bisnis/operasional**

1. Memantau perubahan electricity demand dan generation.  
2. Menemukan pola jam/hari dengan kebutuhan listrik tertinggi.  
3. Mengukur renewable generation share jika data fuel type tersedia.  
4. Menghasilkan prediksi demand satu jam berikutnya.  
5. Menyediakan data yang dapat ditelusuri dari sumber sampai dashboard dan model.  
6. Menunjukkan bahwa platform mampu menangani data duplikat, terlambat, invalid, kegagalan service, dan pemulihan.

### **1.2 Output akhir**

* Pipeline batch terjadwal dan dapat di-rerun/backfill.  
* Stream producer, broker, dan consumer dengan event ID, event time, offset, deduplikasi, dan replay.  
* Penyimpanan lokal raw/bronze, validated/silver, curated/gold.  
* Minimal tiga dataset aktif pada setiap layer.  
* Tiga analytical mart.  
* Minimal 10 query konsumsi dan tiga read-only API.  
* Satu model forecasting dengan minimal dua eksperimen yang dapat dibandingkan.  
* Batch inference atau online inference yang menyimpan prediksi dan model version.  
* Dashboard dinamis dari Gold/serving.  
* Monitoring, structured logs, tiga alert teruji.  
* Role-based access, audit log, backup/restore, unit dan integration tests.  
* Benchmark dan dokumentasi evidence F-01 sampai F-20.

## **2\. Penyesuaian terhadap TBP**

Semua functional requirement pada dokumen TBP berstatus WAJIB. Karena itu, fitur berikut tidak boleh hanya berupa gambar arsitektur atau konfigurasi yang belum dijalankan.

| Requirement | Implementasi proyek | Bukti yang disiapkan |
| :---- | :---- | :---- |
| F-01 Deployment | Docker Compose, network, volume, health check, restart | Compose, topology, health check, restart test |
| F-02 Batch | EIA API/file ingestion, batch\_id, checksum/row count, scheduler | Log run, rerun test, source-target count |
| F-03 Incremental/retry/backfill | Bronze-to-Silver-to-Gold incremental transform | Retry log, backfill dan idempotency test |
| F-04 Streaming | Producer, Redpanda/Kafka, consumer | Topic, offset, throughput, restart replay |
| F-05 Event-time | event\_time, ingest\_time, event\_id, lateness, dedup, DLQ | Duplicate/late event test |
| F-06 Medallion | Minimal 3 dataset aktif per layer | Folder/table, schema, lineage |
| F-07 Storage | Parquet \+ MinIO; PostgreSQL ACID untuk serving | Upsert/replay, snapshot/version audit |
| F-08 Data quality | Rule checks, quarantine, quality gate | PASS/FAIL report dan injected invalid |
| F-09 Governance | Owner, schema, classification, retention, lineage | Metadata catalog dan lineage JSON |
| F-10 Serving | 3 mart, 10 query, 3 read-only API | SQL test, API request/response |
| F-11 ML experiments | Baseline \+ candidate, time split, MLflow | Run comparison, dataset/model version |
| F-12 Inference | Scheduled inference atau online API | Prediction record, invalid input test |
| F-13 Dashboard | Dinamis membaca Gold/serving | KPI, filter, freshness, SQL reconciliation |
| F-14 Monitoring/logging | Infra, job, stream, API, inference metrics | Grafana, structured logs, run\_id |
| F-15 Alerting | Job fail, stream lag/freshness, service/resource | Trigger-delivery-resolve evidence |
| F-16 Security | AuthN/AuthZ, admin/operator/viewer, secret management | 401/403 test, audit log |
| F-17 Recovery | Backup dan restore data, broker state, model/config | Manifest, checksum before-after |
| F-18 Testing | Unit test \>=40%, integration test, reproducibility | Coverage report dan test result |
| F-19 Benchmark | Batch throughput, stream p50/p95, API p95, resource | CSV benchmark dan analisis bottleneck |
| F-20 Demo/report | Demo end-to-end dan evidence matrix | Video, laporan, ADR, kontribusi tim |

## **3\. Sumber Data dan Strategi Akuisisi**

### **3.1 Sumber utama: U.S. Energy Information Administration (EIA)**

Portal: https\://www\.eia.gov/opendata/  
Dokumentasi API: https\://www\.eia.gov/opendata/documentation.php  
Electricity RTO API browser: https\://www\.eia.gov/opendata/browser/electricity/rto

Dataset yang ditargetkan:

1. **RTO/BA region data**: demand aktual, demand forecast, net generation, dan interchange sesuai variabel yang tersedia.  
2. **Fuel-type generation data**: generation menurut jenis sumber energi.  
3. **Interchange data** (opsional): aliran listrik antarwilayah.

API memerlukan API key. Sebelum implementasi, lakukan discovery untuk memastikan BA/respondent, periode, unit, frekuensi, dan variabel tersedia.

### **3.2 Sumber tambahan: Electricity Maps**

Dokumentasi: https\://app.electricitymaps.com/docs

Dapat digunakan untuk renewable share dan carbon intensity jika wilayah, sinyal, dan hak akses API mendukung. Sumber ini bersifat opsional karena coverage dan paket akses dapat berbeda.

### **3.3 Sumber tambahan: Ember**

API: https\://ember-energy.org/data/api/  
Dokumentasi: https\://api.ember-energy.org/v1/docs

Digunakan sebagai konteks tren bulanan/tahunan, bukan sebagai sumber target hourly ML.

### **3.4 Strategi batch dan stream yang sah**

TBP mengizinkan dua jalur yang dikembangkan dari dataset terbuka yang sama, selama keduanya terpisah dan dapat diverifikasi.

* **Batch path:** backfill data EIA untuk periode historis yang ditentukan, misalnya 12–24 bulan.  
* **Stream path:** producer mengirim record historis EIA satu per satu atau per micro-batch ke broker dengan jeda replay. Record tetap berasal dari data sumber nyata, bukan data sintetis.

Untuk setiap event:

* event\_id: hash deterministik dari source \+ respondent \+ series/type \+ timestamp.  
* event\_time: timestamp observasi dari sumber.  
* ingest\_time: waktu event diterima oleh platform.  
* payload\_version: versi skema.  
* source: nama endpoint/sumber.  
* partition\_key: respondent/region.

Replay historis harus diberi label **replay/simulated stream**, bukan live grid telemetry. Ini memenuhi kebutuhan demonstrasi event processing tanpa membuat klaim real-time yang tidak benar.

### **3.5 Legalitas dan provenance**

* Catat nama dataset, URL, tanggal akses, API endpoint, lisensi/terms, atribusi, unit, definisi, dan keterbatasan.  
* Simpan request parameters dan metadata sumber bersama batch.  
* Jangan commit API key.  
* Jangan membuat data sintetis untuk menggantikan data observasi. Invalid event untuk pengujian dapat dibuat sebagai test fixture yang jelas diberi label pengujian dan tidak dipublikasikan ke dataset analitik.

## **4\. Wilayah, Periode, dan Grain**

### **4.1 Wilayah**

Pilih satu Balancing Authority (BA) Amerika Serikat berdasarkan kelengkapan demand dan generation. Jangan mengunci BA sebelum menguji endpoint dan metadata EIA.

Kriteria pemilihan:

1. Demand hourly tersedia.  
2. Net generation tersedia.  
3. Fuel-type generation tersedia jika renewable mix akan dianalisis.  
4. Periode historis cukup panjang.  
5. Timestamp, unit, dan definisi dapat dicocokkan.

### **4.2 Periode**

Target 12–24 bulan hourly untuk prototipe. Jika data tersedia dan waktu ekstraksi memungkinkan, perluas ke 2–3 tahun. Catat daylight saving time, missing timestamps, dan timezone.

### **4.3 Grain**

* bronze\_rto\_demand: satu record sumber demand per respondent dan timestamp.  
* bronze\_rto\_generation: satu record sumber net generation per respondent dan timestamp.  
* bronze\_fuel\_generation: satu record per respondent, timestamp, dan fuel type.  
* Gold demand mart: satu row per respondent per jam.  
* Gold generation mix mart: satu row per respondent, jam, dan fuel type atau satu row per jam dengan fuel-type columns.  
* Gold forecast mart: satu row per target timestamp, model version, dan prediction run.

MW adalah unit daya. Jangan menyebut nilai MW sebagai energi MWh. Jika menghitung energi selama interval satu jam, jelaskan asumsi integrasi dan gunakan MWh.

## **5\. Arsitektur Teknologi Lokal**

### **5.1 Stack yang direkomendasikan**

| Lapisan | Teknologi | Fungsi |
| :---- | :---- | :---- |
| Container deployment | Docker Compose | Menjalankan seluruh service lokal |
| Batch ingestion | Python \+ Requests | Mengambil EIA API |
| Scheduler | Prefect atau cron | Menjadwalkan ingestion dan transform |
| Stream broker | Redpanda (Kafka-compatible) | Topic, partition, offset |
| Stream producer/consumer | Python | Mengirim dan memproses event |
| Object storage | MinIO | Penyimpanan file Parquet |
| Processing | Python \+ Pandas/PyArrow | Cleaning dan transform |
| Serving database | PostgreSQL | ACID tables, marts, API queries |
| API | FastAPI | Read-only serving dan inference bila dipilih |
| ML | Scikit-learn | Forecast demand |
| Experiment tracking | MLflow | Parameter, metrics, artifacts, model version |
| Dashboard | Streamlit | Analitik energi dan prediksi |
| Monitoring | Prometheus \+ Grafana | Infra dan pipeline metrics |
| Alerting | Alertmanager atau mekanisme webhook setara | Notifikasi tiga kondisi |
| Logging | Python structured JSON logs | Diagnosis lintas service |
| Testing | Pytest \+ coverage | Unit/integration tests |

**Storage decision:** gunakan Parquet di MinIO untuk dataset analitik dan PostgreSQL untuk tabel ACID/serving. PostgreSQL menjadi alternatif ACID setara untuk update/upsert bila Iceberg/Delta/Hudi tidak realistis pada resource lokal. Dokumentasikan bahwa PostgreSQL bukan lakehouse table format dan jelaskan keterbatasan snapshot/time travel dibanding Iceberg.

### **5.2 Diagram arsitektur**

                    LOCAL / ON-PREMISE  
\+---------------------------------------------------------------+  
\|                       Docker Compose                          \|  
\|                                                               \|  
\|  EIA API / public files                                       \|  
\|       \|                                                       \|  
\|       v                                                       \|  
\|  Batch Ingestion \-----\> Bronze Parquet \-----\> MinIO           \|  
\|       \|                       \|                               \|  
\|       \|                       v                               \|  
\|       \|                 Silver Validation                     \|  
\|       \|                       \|                               \|  
\|       \|                       v                               \|  
\|       \|                 Gold / Analytical Marts                \|  
\|       \|                       \|                               \|  
\|       \|                       \+------\> PostgreSQL              \|  
\|       \|                                      \|                \|  
\|       v                                      v                \|  
\|  Stream Producer \--\> Redpanda \--\> Consumer \--\> PostgreSQL     \|  
\|                        \|                       \|               \|  
\|                      offsets                   v               \|  
\|                                           FastAPI / Serving    \|  
\|                                              \|                 \|  
\|                           \+------------------+-----------------+  
\|                           \|                  \|                 \|  
\|                        Streamlit           MLflow         SQL clients  
\|                           \|                  \|  
\|                           \+------ ML training/inference  
\|  
\|  Prometheus \--\> Grafana / Alertmanager  
\|  All services \--\> Structured JSON logs  
\+---------------------------------------------------------------+

### **5.3 Resource budget**

Catat resource aktual setiap service. Angka di bawah adalah batas awal konfigurasi, bukan hasil benchmark.

| Service | CPU limit awal | RAM limit awal | Persistent data |
| :---- | ----: | ----: | :---- |
| Redpanda | 1–2 core | 1.5–2 GB | Broker volume |
| MinIO | 0.5–1 core | 512 MB–1 GB | Object volume |
| PostgreSQL | 1–2 core | 1–2 GB | DB volume |
| FastAPI | 0.5 core | 256–512 MB | Stateless |
| Streamlit | 0.5 core | 256–512 MB | Stateless |
| MLflow | 0.5 core | 512 MB | Artifact/metadata |
| Prometheus | 0.5 core | 512 MB | Metrics volume |
| Grafana/Alertmanager | 0.5 core | 256–512 MB | Config/data |
| Batch/consumer/ML job | 1–2 core | 1–2 GB | Logs/artifacts |

Jalankan service bertahap. Bila resource terbatas, kurangi retensi Prometheus, gunakan satu broker node lokal, dan jangan mengaktifkan seluruh komponen berat bersamaan saat development. Catat CPU/RAM/disk aktual untuk laporan F-19.

## **6\. Medallion Architecture**

TBP mensyaratkan minimal tiga dataset aktif pada setiap layer. Rancangan berikut membuat tiga dataset utama di masing-masing layer.

### **6.1 Bronze — raw source-preserving**

| Dataset | Isi |
| :---- | :---- |
| bronze\_rto\_demand | Respons demand EIA beserta metadata ingestion |
| bronze\_rto\_generation | Respons net generation EIA |
| bronze\_fuel\_generation | Respons generation berdasarkan fuel type |

Metadata wajib:

* batch\_id  
* source  
* source\_endpoint  
* ingest\_time  
* source\_timestamp  
* checksum atau row count  
* schema\_version  
* raw\_file\_path

Bronze tidak menghapus data sumber. Simpan raw response untuk replay dan audit.

### **6.2 Silver — validated and normalized**

| Dataset | Isi |
| :---- | :---- |
| silver\_demand\_hourly | Timestamp UTC, respondent, demand MW tervalidasi |
| silver\_generation\_hourly | Net generation MW tervalidasi |
| silver\_fuel\_generation\_hourly | Fuel type dan generation MW ternormalisasi |

Pemeriksaan:

* not-null timestamp/respondent/value;  
* tipe data;  
* unit;  
* range;  
* uniqueness/business key;  
* urutan timestamp;  
* cross-dataset consistency;  
* mapping fuel type;  
* quarantine record invalid.

### **6.3 Gold — curated consumer datasets**

| Dataset | Isi |
| :---- | :---- |
| gold\_demand\_mart | Demand, lag/rolling features, peak-hour indicators |
| gold\_generation\_mix\_mart | Total generation, generation by fuel, renewable share jika valid |
| gold\_forecast\_mart | Actual vs predicted demand, model version, error metrics |

Tiga dataset Gold sekaligus menjadi dasar tiga analytical mart untuk consumer.

### **6.4 Data lineage**

Catat hubungan:

source → bronze dataset → batch/stream run → silver dataset → quality report → gold mart → API/dashboard/ML

Setiap run memiliki run\_id. Simpan lineage sebagai JSON atau tabel metadata. Lineage harus berasal dari job yang benar-benar dijalankan, bukan hanya diagram statis.

## **7\. Batch Processing, Scheduling, Retry, dan Backfill**

### **7.1 Batch workflow**

1. Scheduler memicu ingestion berdasarkan jadwal.  
2. Ingestion memanggil EIA API dengan rentang waktu terkontrol.  
3. Respons disimpan ke Bronze/MinIO sebagai Parquet dan/atau raw JSON.  
4. Job menulis batch\_id, source, ingest time, row count, checksum.  
5. Transform Bronze ke Silver.  
6. Data quality gate memutuskan publish atau quarantine.  
7. Silver ke Gold dengan upsert berdasarkan business key.  
8. Job menyimpan status, durasi, jumlah row, dan error.

### **7.2 Idempotency**

Gunakan unique key:

* Demand: (respondent, timestamp\_utc, series\_type).  
* Generation: (respondent, timestamp\_utc, series\_type).  
* Fuel: (respondent, timestamp\_utc, fuel\_type).

Gunakan deterministic file naming dan PostgreSQL INSERT ... ON CONFLICT DO UPDATE atau merge setara. Rerun batch yang sama tidak boleh menggandakan record.

### **7.3 Retry dan backfill**

* Retry untuk HTTP transient errors dengan exponential backoff dan batas percobaan.  
* Job gagal menyimpan status dan error.  
* Backfill menerima start\_date dan end\_date.  
* Backfill rentang sama dua kali menghasilkan hasil semantik yang sama.  
* Perubahan source diproses dengan kebijakan upsert dan tercatat pada audit metadata.

### **7.4 Bukti**

* Log dua ingestion dengan source/target row count.  
* Uji rerun batch sama.  
* Uji kegagalan di tengah job lalu retry.  
* Uji backfill rentang tanggal yang sama.  
* Uji perubahan record sumber jika endpoint mendukung revisi.

## **8\. Stream Processing**

### **8.1 Topik**

* electricity.demand.raw  
* electricity.generation.raw  
* electricity.fuel\_generation.raw  
* electricity.events.dlq

Gunakan key respondent/region untuk menjaga urutan event dalam partition. Jumlah partition dibuat sederhana pada prototipe dan alasan pemilihannya dicatat di ADR.

### **8.2 Event contract**

{  
  "event\_id": "deterministic-source-record-id",  
  "event\_time": "2026-01-01T10:00:00Z",  
  "ingest\_time": "2026-01-01T10:00:03Z",  
  "payload\_version": "1.0",  
  "source": "EIA",  
  "respondent": "SELECTED\_BA",  
  "series\_type": "demand",  
  "value": 42500.0,  
  "unit": "MW"  
}  
Contoh di atas hanya contoh struktur, bukan observasi aktual.

### **8.3 Event-time dan late event policy**

* event\_time: waktu observasi dari sumber.  
* ingest\_time: waktu platform menerima event.  
* Allowed lateness awal: 2 jam untuk simulasi; sesuaikan setelah mengukur keterlambatan sumber.  
* Event lebih lambat dari watermark: simpan ke late-event path dan lakukan koreksi Gold melalui backfill/upsert.  
* Duplicate event\_id: diproses satu kali secara semantik.  
* Invalid schema/value: kirim ke DLQ dengan alasan.

### **8.4 Delivery semantics**

Pilih at-least-once delivery dengan consumer idempotency:

* Consumer commit offset setelah write berhasil.  
* Jika crash sebelum commit, event mungkin diterima ulang.  
* Unique constraint pada event\_id mencegah duplikasi efek di PostgreSQL.  
* Jelaskan bahwa ini bukan exactly-once end-to-end.

### **8.5 Uji stream wajib**

1. Producer mengirim event tanpa trigger manual.  
2. Consumer aktif dan memproses event.  
3. Matikan consumer saat producer tetap berjalan.  
4. Pastikan backlog/lag meningkat.  
5. Hidupkan consumer kembali.  
6. Pastikan pending event diproses.  
7. Kirim duplicate event ID.  
8. Kirim event dengan event\_time terlambat/tidak berurutan.  
9. Kirim payload malformed dan verifikasi DLQ.

## **9\. Storage dan Serving**

### **9.1 Object storage**

MinIO menyimpan Parquet dengan layout partisi:

energy-lake/  
├── bronze/  
│   ├── rto\_demand/date=YYYY-MM-DD/  
│   ├── rto\_generation/date=YYYY-MM-DD/  
│   └── fuel\_generation/date=YYYY-MM-DD/  
├── silver/  
│   ├── demand\_hourly/date=YYYY-MM-DD/  
│   ├── generation\_hourly/date=YYYY-MM-DD/  
│   └── fuel\_generation\_hourly/date=YYYY-MM-DD/  
└── gold/  
    ├── demand\_mart/date=YYYY-MM-DD/  
    ├── generation\_mix\_mart/date=YYYY-MM-DD/  
    └── forecast\_mart/date=YYYY-MM-DD/

### **9.2 PostgreSQL**

PostgreSQL menyimpan:

* serving marts atau materialized views;  
* event registry/deduplication keys;  
* predictions;  
* run metadata;  
* quality reports;  
* lineage;  
* users/roles dan audit events.

Gunakan transaksi, unique constraints, upsert, dan migration version. Dokumentasikan bahwa mekanisme ACID PostgreSQL menjadi alternatif table-format transactional untuk hardware compact, dengan keterbatasan snapshot/time travel pada file lake.

### **9.3 Retention**

* Raw Bronze dipertahankan untuk replay dan audit sesuai ruang disk.  
* Silver/Gold dipertahankan untuk analisis dan serving.  
* Log dan metrics memiliki retensi terbatas yang ditulis di metadata.  
* Backup dipisah dari volume utama.

## **10\. Data Quality Gate dan Quarantine**

### **10.1 Rules**

| Rule | Dataset | Contoh kondisi gagal |
| :---- | :---- | :---- |
| Not-null | Semua | event\_time/respondent/value null |
| Type | Semua | timestamp atau value gagal parse |
| Range | Demand/generation | nilai negatif tanpa justifikasi definisi sumber |
| Unique | Semua | business key/event\_id duplikat |
| Unit | Semua | unit bukan MW pada kolom MW |
| Timestamp | Semua | timestamp invalid atau tidak dapat dinormalisasi |
| Cross-dataset | Demand/generation | ketidakcocokan wilayah/timestamp |
| Fuel mapping | Fuel generation | kategori tidak dikenali |

### **10.2 Quality gate**

* Setiap row mendapat status valid, quarantined, atau rejected.  
* Invalid row disimpan dengan failure\_reason, run\_id, dan raw reference.  
* Gold hanya menerima record yang lolos rule wajib.  
* Setiap run menghasilkan JSON/CSV report berisi total, pass count, fail count, pass ratio, dan status publish.  
* Jika threshold kualitas gagal, job harus memblokir publish atau menghasilkan degraded state yang terukur.

Untuk menguji quality gate, gunakan test fixture invalid yang tidak bercampur dengan data observasi resmi.

## **11\. Governance, Metadata, dan Lineage**

Metadata minimum per dataset:

* dataset name dan description;  
* owner;  
* source dan URL;  
* schema dan schema version;  
* classification;  
* license/terms;  
* unit dan grain;  
* retention;  
* refresh schedule;  
* storage location;  
* quality rules;  
* downstream consumers.

Lineage minimum:

* input dataset;  
* job name;  
* run\_id;  
* start/end time;  
* output dataset;  
* row counts;  
* quality status;  
* consumer (mart/API/dashboard/ML).

Implementasi compact: metadata YAML di repository dan lineage JSON/tabel PostgreSQL. Ini dapat diterima sebagai alternatif ringan jika isinya benar-benar dihasilkan dan diverifikasi.

## **12\. Analytical Marts, SQL Queries, dan API**

### **12.1 Tiga analytical mart**

#### **Mart 1 — mart\_electricity\_demand**

Pertanyaan: kapan demand tinggi, bagaimana pola weekday/weekend, dan berapa demand aktual/forecast?

#### **Mart 2 — mart\_generation\_mix**

Pertanyaan: bagaimana total generation dan komposisi fuel type berubah? Berapa renewable share jika data lengkap?

#### **Mart 3 — mart\_demand\_forecast\_performance**

Pertanyaan: seberapa akurat model, kapan error tinggi, dan bagaimana prediksi dibanding actual?

### **12.2 Sepuluh query konsumen**

1. Latest demand per wilayah.  
2. Demand dan net generation per jam.  
3. Top 10 peak-demand timestamps.  
4. Average demand per hour-of-day.  
5. Weekday vs weekend demand profile.  
6. Generation mix per fuel type.  
7. Renewable share per hari/bulan.  
8. Demand forecast vs actual.  
9. MAE/RMSE per model version.  
10. Data freshness dan quality status per dataset.

Query renewable share harus mengembalikan status unavailable jika kategori/coverage sumber tidak lengkap.

### **12.3 Tiga read-only API**

* GET /api/v1/demand?start=\&end=\&region=  
* GET /api/v1/generation/mix?start=\&end=\&region=  
* GET /api/v1/forecast/latest?region=

Tambahan operasional:

* GET /health  
* GET /ready  
* GET /metrics (jika diekspos melalui service metrics)

Dokumentasikan parameter, schema respons, status code, freshness, dan error untuk tanggal invalid. API analitik read-only; endpoint admin tidak boleh dapat diakses viewer.

## **13\. Machine Learning dan Experiment Tracking**

### **13.1 Target**

Prediksi electricity demand satu jam ke depan untuk satu BA.

### **13.2 Fitur**

* lag 1, 2, 24, dan 168 jam (jika tersedia);  
* rolling mean 3/24 jam;  
* rolling standard deviation 24 jam;  
* hour, day-of-week, weekend, month;  
* fitur generation hanya jika tersedia pada waktu prediksi dan tidak menyebabkan leakage.

### **13.3 Eksperimen**

* Experiment A: naive/seasonal naive baseline.  
* Experiment B: Random Forest Regressor.  
* Opsional Experiment C: HistGradientBoostingRegressor.

Dua eksperimen minimal harus memakai test set yang sama agar dapat dibandingkan.

### **13.4 Evaluasi**

* MAE (MW).  
* RMSE (MW).  
* MAPE/sMAPE jika sesuai dan nilai aktual tidak mendekati nol.

Gunakan chronological split, misalnya 70% train, 15% validation, 15% test. Fit preprocessing hanya pada train. Lag/rolling features hanya boleh menggunakan informasi sebelum target.

### **13.5 Versioning dan MLflow**

Simpan:

* dataset version / Gold partition / data hash;  
* code commit;  
* random seed;  
* feature list;  
* parameter;  
* metrics;  
* model artifact;  
* model version;  
* run\_id.

### **13.6 Inference integration**

Pilih scheduled batch inference agar lebih mudah dioperasikan:

1. Job membaca record Gold terbaru.  
2. Memuat model version tertentu.  
3. Membuat prediksi t+1.  
4. Menyimpan prediction record.

Tabel fact\_prediction:

* input\_record\_id  
* target\_timestamp  
* predicted\_demand\_mw  
* model\_version  
* predicted\_at  
* status  
* error\_message

Setelah actual target tersedia, update actual\_demand\_mw dan error. Uji input invalid dan model artifact tidak ditemukan.

## **14\. Dashboard untuk Decision Making**

Dashboard membaca data dari API/serving mart, bukan langsung dari file mentah.

### **14.1 KPI minimum**

1. Latest electricity demand (MW).  
2. Latest net generation (MW).  
3. Predicted demand next hour (MW).  
4. Peak demand (MW).  
5. Renewable share (%) jika valid.  
6. Data freshness / last updated.

### **14.2 Visualisasi**

* Demand vs generation time series.  
* Actual vs predicted demand.  
* Generation mix by fuel type.  
* Renewable share trend.  
* Average demand by hour.  
* Weekday vs weekend.  
* Peak demand table.  
* Data quality/freshness status.

### **14.3 Filter minimum**

* Date/time range.  
* Region/BA atau fuel type (sesuai dashboard).

### **14.4 Acceptance test**

* Perubahan data serving tercermin setelah refresh.  
* Minimal empat KPI.  
* Minimal dua filter.  
* Waktu refresh/freshness terlihat.  
* Forecast/ML insight ditampilkan.  
* Dua rentang tanggal direkonsiliasi dengan query SQL.

## **15\. Monitoring, Structured Logging, dan Alerting**

### **15.1 Metrics**

Infrastructure:

* CPU usage;  
* memory usage;  
* disk usage;  
* service up/down.

Batch:

* job status;  
* duration;  
* input/output row count;  
* retry count;  
* last successful run.

Stream:

* consumer lag;  
* events/sec;  
* event processing latency;  
* late/duplicate/DLQ count;  
* last event timestamp.

Serving/ML:

* API request count dan latency;  
* error rate;  
* inference duration;  
* prediction status;  
* model version.

### **15.2 Structured logs**

Format JSON minimum:

* timestamp  
* severity  
* service  
* run\_id  
* event\_id jika relevan  
* message  
* error\_code  
* duration\_ms

Gunakan run\_id untuk menelusuri satu batch dari ingestion sampai Gold/serving.

### **15.3 Tiga alert wajib**

| Alert | Trigger awal | Severity | Tindakan |
| :---- | :---- | :---- | :---- |
| A — Batch job failed | Job status failed setelah retry habis | Critical | Periksa log/run\_id, perbaiki, rerun |
| B — Stream lag/freshness high | Consumer lag atau freshness melewati threshold yang ditetapkan | Warning | Periksa broker, consumer, source delay |
| C — Service/resource problem | Service down atau CPU/RAM/disk melewati threshold selama window tertentu | Critical/Warning | Restart/recover sesuai runbook |

Setiap alert harus diuji dari trigger, notifikasi, sampai resolved. Catat threshold, evaluation window, severity, owner, notification channel, dan log pengiriman. Notifikasi dapat memakai webhook lokal atau channel yang tersedia; jangan mengklaim terkirim jika belum diuji.

## **16\. Security dan Audit**

### **16.1 Role**

| Role | Hak |
| :---- | :---- |
| Admin | Mengelola user, konfigurasi, dan operasi |
| Operator | Menjalankan/retry job dan melihat operasi |
| Viewer | Membaca dashboard, mart, dan endpoint read-only |

### **16.2 Kontrol**

* Authentication untuk API.  
* Authorization berbasis role.  
* Viewer tidak dapat menjalankan job atau operasi admin.  
* Secret di .env/secret file yang tidak masuk Git.  
* .env masuk .gitignore.  
* Batasi port yang diekspos ke host.  
* Gunakan internal Docker network antar-service.  
* Catat akses sensitif di audit log.  
* Dokumentasikan risiko demo lokal dan batasan TLS.

### **16.3 Pengujian**

* Request tanpa token menghasilkan 401\.  
* Role tidak berwenang menghasilkan 403\.  
* Viewer dapat membaca endpoint yang diizinkan.  
* Viewer gagal memanggil endpoint admin.  
* API key EIA tidak ditemukan di repository.  
* Audit event tercatat untuk akses sensitif.

## **17\. Backup, Restore, dan Recovery**

### **17.1 State yang perlu dipertahankan**

* MinIO object data;  
* PostgreSQL database dan migration state;  
* broker topic/offset atau strategi replay;  
* MLflow metadata dan model artifacts;  
* konfigurasi deployment;  
* metadata/lineage.

### **17.2 Strategi**

* Backup PostgreSQL menggunakan pg\_dump.  
* Backup MinIO bucket menggunakan mirror/copy ke lokasi backup lokal terpisah.  
* Simpan konfigurasi dan migration dalam Git tanpa secret.  
* Broker state dapat dipulihkan dari volume atau direkonstruksi dengan replay dari Bronze; dokumentasikan pilihan.  
* Model artifact disimpan di persistent volume dan direferensikan melalui model version.

### **17.3 Recovery test**

1. Catat row count dan checksum sebelum failure.  
2. Hentikan satu service atau hapus container (bukan volume).  
3. Jalankan restart/redeploy.  
4. Lakukan restore dari backup pada skenario terpisah.  
5. Bandingkan row count/checksum setelah recovery.  
6. Pastikan API/dashboard kembali sehat.  
7. Catat waktu recovery dan data yang hilang/berhasil dipulihkan.

Jangan mengklaim high availability. Klaim yang tepat adalah recovery/restart teruji pada skenario yang benar-benar dilakukan.

## **18\. Testing dan Reproducibility**

### **18.1 Unit test**

Target coverage minimal 40%.

Modul prioritas:

* parser API;  
* timestamp normalization;  
* event ID generation;  
* deduplication;  
* data quality rules;  
* unit conversion;  
* feature engineering;  
* prediction input validation;  
* API parameter validation;  
* role authorization.

### **18.2 Integration test**

* EIA response/sample fixture → Bronze.  
* Bronze → Silver.  
* Silver → Gold.  
* Producer → broker → consumer → PostgreSQL.  
* Gold → API response.  
* Gold → ML inference → prediction table.  
* Dashboard query → serving mart.

### **18.3 Reproducibility**

* Pin dependency versions.  
* Simpan .env.example.  
* Sediakan migration/schema SQL.  
* Gunakan seed konsisten untuk model.  
* Simpan commit hash, dataset version, dan model version.  
* README berisi clean deployment dan test commands.

## **19\. Benchmark dan Trade-off**

### **19.1 Benchmark wajib**

| Area | Metrik |
| :---- | :---- |
| Batch | Rows/sec, total duration, file size |
| Stream | Throughput events/sec |
| Stream freshness | p50 dan p95 event processing latency |
| Serving | API/query p50 dan p95 latency |
| Infrastructure | CPU, RAM, disk usage |
| ML | Training duration, inference latency, MAE/RMSE |

### **19.2 Metode**

* Catat hardware dan resource limit.  
* Gunakan dataset dan konfigurasi yang sama.  
* Jalankan warm-up.  
* Ambil beberapa pengulangan.  
* Simpan raw benchmark CSV.  
* Bandingkan sebelum/sesudah optimasi bila sempat.  
* Jelaskan bottleneck dan trade-off.

### **19.3 Architecture Decision Records**

Buat lima ADR:

* **ADR-01 Broker:** Redpanda vs Kafka; alasan broker, partition, ack, offset, at-least-once.  
* **ADR-02 Storage:** MinIO \+ Parquet \+ PostgreSQL ACID; alasan format, partisi, retensi, keterbatasan tanpa Iceberg.  
* **ADR-03 Processing:** Python/Pandas \+ Prefect/cron; alasan batch/stream processor dan batas resource.  
* **ADR-04 ML serving:** scheduled batch inference vs online API; alasan baseline dan keamanan.  
* **ADR-05 Recovery:** backup/restore, replay, failure yang ditoleransi dan tidak ditoleransi.

## **20\. Rencana Kerja 4 Minggu**

Rencana ini padat karena semua F-01 sampai F-20 berstatus wajib. Pekerjaan dilakukan secara paralel bila anggota tim lebih dari satu.

### **Minggu 1 — Data foundation, deployment, batch, dan medallion**

**Fokus:** F-01, F-02, F-03, F-06, F-07, F-08, F-09.

Hari 1:

* Finalisasi BA, periode, dan variabel EIA.  
* Buat data contract dan data dictionary.  
* Buat repository, .env.example, dan ADR awal.

Hari 2:

* Docker Compose dasar.  
* PostgreSQL dan MinIO.  
* Health check, volume, network, dan resource limits.

Hari 3:

* EIA ingestion.  
* Bronze datasets: demand, net generation, fuel generation.  
* Batch metadata, row count, checksum.

Hari 4:

* Silver transform dan data quality rules.  
* Quarantine invalid records.  
* Gold marts awal dan Parquet layout.

Hari 5:

* Scheduler, retry, idempotent rerun, backfill.  
* Metadata dan lineage JSON.  
* Integration test batch.

**Deliverable:** deployment lokal dasar, tiga Bronze, tiga Silver, tiga Gold dataset, batch logs, DQ report, dan lineage awal.

### **Minggu 2 — Streaming, serving, dan ML**

**Fokus:** F-04, F-05, F-10, F-11, F-12.

Hari 1:

* Redpanda topic, producer, consumer.  
* Event schema, event ID, event time, ingest time.

Hari 2:

* Offset/ack, deduplication, late event policy, DLQ.  
* Consumer restart, backlog, replay test.

Hari 3:

* Tiga analytical marts final.  
* Sepuluh SQL query.  
* Tiga read-only API FastAPI.

Hari 4:

* Feature engineering dan chronological split.  
* Baseline naive/seasonal naive.  
* Random Forest candidate.

Hari 5:

* MLflow tracking dan model artifacts.  
* Scheduled inference dan predictions table.  
* Invalid input/model error test.

**Deliverable:** streaming end-to-end, lag/replay evidence, serving SQL/API, dua eksperimen ML, dan inference terintegrasi.

### **Minggu 3 — Dashboard, observability, security, recovery**

**Fokus:** F-13, F-14, F-15, F-16, F-17.

Hari 1:

* Dashboard Streamlit dari API/Gold.  
* KPI, filter, forecast, data freshness.

Hari 2:

* Prometheus metrics dan Grafana.  
* Structured logs, run\_id, service health.

Hari 3:

* Tiga alert: batch failed, stream lag/freshness, service/resource.  
* Uji trigger, delivery, resolve.

Hari 4:

* Authentication dan role admin/operator/viewer.  
* Uji 401/403 dan audit log.  
* Secret/network review.

Hari 5:

* Backup PostgreSQL dan MinIO.  
* Restart dan restore test.  
* Recovery evidence.

**Deliverable:** dashboard dinamis, metrics/logs, tiga alert end-to-end, security tests, backup/restore evidence.

### **Minggu 4 — Testing, benchmark, dokumentasi, demo**

**Fokus:** F-18, F-19, F-20 dan penyempurnaan seluruh requirement.

Hari 1:

* Unit tests dan coverage \>=40%.  
* Integration tests.  
* Perbaikan bug pipeline.

Hari 2:

* Batch throughput benchmark.  
* Stream p50/p95 freshness.  
* API p50/p95 dan resource usage.

Hari 3:

* Reconciliation dashboard vs SQL.  
* Fault injection dan recovery final.  
* Lengkapi ADR dan runbook.

Hari 4:

* README clean deployment.  
* Evidence matrix F-01 sampai F-20.  
* Dokumentasi data provenance, lisensi, keterbatasan.

Hari 5:

* Demo end-to-end.  
* Rekam video.  
* Presentasi dan pembagian kontribusi anggota.

**Deliverable:** release candidate, test report, benchmark CSV/grafik, evidence matrix, README, video demo, dan laporan.

## **21\. Opsi Kompresi 3 Minggu**

Tiga minggu hanya realistis bila tim bekerja paralel dan ruang lingkup dikunci sejak awal. Jangan menghapus requirement wajib; sederhanakan implementasi.

| Minggu | Fokus |
| :---- | :---- |
| 1 | Docker Compose, EIA ingestion, Bronze/Silver/Gold, DQ, batch retry/backfill |
| 2 | Redpanda stream, event-time/dedup/DLQ, marts/API, MLflow dan inference |
| 3 | Dashboard, monitoring, tiga alert, security, backup/restore, tests, benchmark, demo |

Yang dipangkas:

* Hanya satu BA.  
* Satu model candidate di luar baseline.  
* Satu broker node lokal.  
* Tidak menggunakan Kubernetes.  
* Tidak menggunakan Spark/Flink.  
* PostgreSQL ACID sebagai alternatif table format, disertai ADR.  
* Tidak wajib mengintegrasikan Electricity Maps dan Ember bila menambah risiko.  
* Carbon intensity menjadi fitur opsional.  
* Tidak membuat multi-region atau multi-model.

**Peringatan:** tiga minggu berisiko tinggi untuk menguji semua alert, recovery, security, dan benchmark secara menyeluruh. Empat minggu lebih disarankan.

## **22\. Struktur Repository**

renewable-energy-platform/  
├── docker-compose.yml  
├── .env.example  
├── .gitignore  
├── README.md  
├── requirements/  
├── configs/  
│   ├── data\_contracts/  
│   ├── quality\_rules/  
│   └── alerts/  
├── infra/  
│   ├── prometheus/  
│   ├── grafana/  
│   ├── alertmanager/  
│   └── postgres/  
├── src/  
│   ├── ingestion/  
│   ├── batch/  
│   ├── streaming/  
│   ├── quality/  
│   ├── medallion/  
│   ├── serving/  
│   ├── ml/  
│   ├── governance/  
│   └── observability/  
├── sql/  
│   ├── bronze/  
│   ├── silver/  
│   ├── gold/  
│   └── marts/  
├── dashboard/  
├── tests/  
│   ├── unit/  
│   ├── integration/  
│   └── fixtures/  
├── data/  
│   ├── local\_samples/  
│   └── benchmark/  
├── artifacts/  
│   └── models/  
├── docs/  
│   ├── architecture/  
│   ├── adr/  
│   ├── runbooks/  
│   ├── evidence/  
│   └── data\_dictionary.md  
└── scripts/  
    ├── bootstrap.sh  
    ├── backfill.py  
    ├── replay.py  
    ├── backup.sh  
    └── restore.sh

## **23\. Evidence Matrix untuk Penilaian**

Setiap requirement harus memiliki bukti yang dapat dijalankan atau diperiksa.

| F-ID | Evidence minimum |
| :---- | :---- |
| F-01 | Compose, topology, ports/volumes, health check, restart |
| F-02 | Batch run log, batch\_id, checksum/row count, rerun |
| F-03 | Retry log, backfill command, before/after query |
| F-04 | Producer/consumer log, topic/partition, offset, lag |
| F-05 | Duplicate, late, out-of-order, DLQ test |
| F-06 | Tiga dataset per layer, schema, lineage |
| F-07 | Parquet files, PostgreSQL upsert, version/audit evidence |
| F-08 | DQ report, invalid fixture, quarantine, blocked publish |
| F-09 | Metadata catalog, ownership, retention, lineage run\_id |
| F-10 | Tiga mart, 10 query, tiga API, OpenAPI |
| F-11 | Dua MLflow runs, dataset/model version, metrics |
| F-12 | Prediction table/API log, valid dan invalid inference |
| F-13 | Dashboard, dua filter, empat KPI, SQL reconciliation |
| F-14 | Grafana, JSON logs, run\_id correlation |
| F-15 | Tiga alert trigger-delivery-resolve |
| F-16 | Role matrix, 401/403, secret audit, access log |
| F-17 | Backup manifest, restore command, checksum |
| F-18 | Coverage \>=40%, unit/integration test report |
| F-19 | Benchmark CSV, p50/p95, resource profile |
| F-20 | Video demo, laporan, ADR, evidence index, kontribusi |

## **24\. Risiko dan Mitigasi**

| Risiko | Dampak | Mitigasi |
| :---- | :---- | :---- |
| EIA tidak menyediakan seluruh variabel untuk BA pilihan | Renewable analysis tidak lengkap | Discovery API pada minggu pertama; demand forecasting tetap jadi core |
| Electricity Maps API tidak tersedia | Carbon intensity tidak ada | Jadikan opsional, jangan menghambat pipeline |
| Resource laptop terbatas | Banyak container gagal berjalan | Compose profile, resource limits, service bertahap |
| Stream source tidak live | Klaim streaming tidak akurat | Label historical replay; jelaskan event contract dan replay |
| Consumer crash menyebabkan duplikasi | Gold/serving salah | At-least-once \+ event\_id unique constraint |
| Timestamp DST | Lag dan join salah | UTC canonical, timezone metadata, audit missing/duplicate |
| ML leakage | Evaluasi terlalu optimistis | Chronological split dan fitur hanya dari masa lalu |
| Observability terlambat | Tidak sempat menguji alert | Siapkan Prometheus/log schema sejak minggu pertama |
| Scope terlalu luas | Demo tidak selesai | Kunci satu BA, satu target ML, satu broker, tiga mart |

## **25\. Definition of Done**

Proyek dinyatakan selesai jika:

* ☐ Semua service utama berjalan lokal melalui Docker Compose.  
* ☐ Persistent volume dan health checks teruji.  
* ☐ Batch ingestion terjadwal, idempotent, retryable, dan mendukung backfill.  
* ☐ Stream producer/consumer berjalan otomatis.  
* ☐ Event ID, event time, ingest time, offset, dedup, lateness, dan DLQ teruji.  
* ☐ Bronze, Silver, Gold masing-masing memiliki minimal tiga dataset aktif.  
* ☐ Parquet tersimpan di object storage dan serving ACID tersedia.  
* ☐ Data quality gate dan quarantine berjalan.  
* ☐ Metadata dan lineage dari sumber sampai consumer dapat ditelusuri.  
* ☐ Tiga mart, 10 query, dan tiga API tersedia.  
* ☐ Dua eksperimen ML dapat dibandingkan dan tercatat.  
* ☐ Inference terintegrasi serta prediksi dapat ditelusuri ke input dan model.  
* ☐ Dashboard dinamis memiliki empat KPI, dua filter, freshness, dan ML insight.  
* ☐ Metrics dan structured logs tersedia.  
* ☐ Tiga alert berhasil trigger, mengirim notifikasi, dan resolved.  
* ☐ Authentication, authorization, audit, dan secret handling diuji.  
* ☐ Backup dan restore berhasil diverifikasi.  
* ☐ Unit test coverage minimal 40% dan integration tests berjalan.  
* ☐ Benchmark batch, stream, serving, dan resource terdokumentasi.  
* ☐ ADR, README, runbook, video demo, dan evidence matrix tersedia.

## **26\. Referensi**

1. U.S. Energy Information Administration — Open Data: https\://www\.eia.gov/opendata/  
2. EIA — API Documentation: https\://www\.eia.gov/opendata/documentation.php  
3. EIA — Electricity RTO API: https\://www\.eia.gov/opendata/browser/electricity/rto  
4. Electricity Maps — API Documentation: https\://app.electricitymaps.com/docs  
5. Ember — Electricity Data API: https\://ember-energy.org/data/api/  
6. Ember — API Documentation: https\://api.ember-energy.org/v1/docs  
7. Docker Compose Documentation: https\://docs.docker.com/compose/  
8. Redpanda Documentation: https\://docs.redpanda.com/  
9. MinIO Documentation: https\://min.io/docs/  
10. PostgreSQL Documentation: https\://www\.postgresql.org/docs/  
11. MLflow Documentation: https\://mlflow.org/docs/latest/  
12. Prometheus Documentation: https\://prometheus.io/docs/  
13. Grafana Documentation: https\://grafana.com/docs/  
14. FastAPI Documentation: https\://fastapi.tiangolo.com/

**Catatan validasi:** endpoint, BA coverage, API access, lisensi/terms, unit, dan periode data harus diverifikasi saat ingestion. Jangan menyatakan fitur opsional tersedia sebelum pengujian sumber.