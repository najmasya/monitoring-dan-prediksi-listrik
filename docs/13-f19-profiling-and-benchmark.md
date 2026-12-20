# F-19 Profiling, Benchmark, dan Analisis Trade-off

Dokumen ini mencatat pengukuran live pada deployment single-node tanggal 19 Desember 2026. Pengujian dilakukan setelah seluruh service dan profile monitoring aktif. Semua 20 target Prometheus berstatus `up` sebelum dan sesudah pengujian.

## 1. Lingkungan Uji

| Item | Nilai |
|---|---|
| Topologi | Single-node Docker Compose |
| CPU yang tersedia untuk Docker | 20 logical CPU |
| Memori yang tersedia untuk Docker | 7,61 GiB |
| Storage driver | `overlayfs` |
| Serving API host | `http://127.0.0.1:18001` |
| Inference API host | `http://127.0.0.1:18000` |
| MLflow | `http://127.0.0.1:5000`, experiment `model_benchmark` ID 5 |
| Target data | Estimasi demand Electricity Maps, bukan pengukuran beban aktual |
| Status akhir | 20/20 target Prometheus `up`; inference `status=ok`, model dan DB aktif |

## 2. Benchmark Model

Benchmark menjalankan `services/trainer/app/benchmark.py` untuk `hourly`, `daily_avg`, `daily_peak`, `weekly_avg`, dan `weekly_peak`. Setiap frekuensi membandingkan Random Forest, HistGradientBoosting, Extra Trees, seasonal naive, dan persistence drift pada split kronologis yang sama. Full run menghasilkan 30 run MLflow; satu pengulangan hourly untuk profiling resource menambah 6 run, sehingga experiment berisi 36 run berstatus `FINISHED`.

### 2.1 Pemenang Validation per Frekuensi

| Frekuensi | Kandidat | Val MAE | Test MAE | Val MAPE | Fit | Ukuran Model | Run ID |
|---|---|---:|---:|---:|---:|---:|---|
| Hourly | Extra Trees diff | 384,58 | 488,77 | 0,73% | 5,519 s | 880,14 MB | `681a041ee69143f7bbd57cd886c298a5` |
| Daily average | HistGradientBoosting diff | 740,68 | 962,40 | 1,42% | 0,307 s | 0,73 MB | `e050918513ef4b23b051d5d4c28c9783` |
| Daily peak | HistGradientBoosting diff | 824,59 | 1.162,95 | 1,50% | 0,311 s | 0,73 MB | `a75a03b613cc4728bac14c8295db88c4` |
| Weekly average | Extra Trees diff | 452,42 | 1.302,24 | 0,86% | 0,231 s | 4,21 MB | `172d2e8277b34cceac5306ba6551ff23` |
| Weekly peak | HistGradientBoosting diff | 745,10 | 1.687,47 | 1,28% | 0,048 s | 0,15 MB | `33f3a9dcf5e4485eb96b7de846450adc` |

Ukuran menggunakan byte desimal dari MLflow. Angka akurasi hanya berlaku terhadap target estimasi Electricity Maps.

### 2.2 Detail Trade-off Hourly

| Kandidat | Val MAE | Test MAE | Ukuran | Keputusan |
|---|---:|---:|---:|---|
| Extra Trees diff | 384,58 | 488,77 | 880,14 MB | Val terbaik, tetapi 17,6x di atas guardrail 50 MB; tidak layak dipromosikan |
| Random Forest diff | 384,86 | 489,72 | 556,50 MB | Akurasi dekat Extra Trees, tetapi juga melewati guardrail |
| HistGradientBoosting diff | 390,42 | **472,86** | **0,57 MB** | Val 1,5% lebih buruk, tetapi test terbaik dan ukuran sangat kecil |
| Persistence drift | 480,50 | 512,16 | 0 | Baseline murah, akurasi lebih rendah |
| Seasonal naive | 2.340,20 | 2.454,73 | 0 | Tidak kompetitif pada dataset ini |

Benchmark tree memakai estimator generik `n_jobs=-1`, sedangkan champion produksi Random Forest menggunakan batas depth dan minimum leaf. Karena itu hasil benchmark dipakai untuk trade-off, bukan untuk mengganti champion secara otomatis. Guardrail promosi produksi tetap `PROMOTION_MAX_MODEL_BYTES=50000000`.

### 2.3 Catatan Validitas

- Benchmark utility memakai satu split kronologis dengan `folds_ok=1`. Training weekly produksi tetap memakai rolling-origin sesuai konfigurasi trainer.
- Selisih validation dan test weekly menunjukkan distribution shift. Weekly average Extra Trees memiliki validation terbaik, tetapi Random Forest memiliki test MAE lebih rendah (1.138,31 dibanding 1.302,24).
- Container benchmark tidak menemukan executable Git, sehingga MLflow mengeluarkan peringatan bahwa SHA Git tidak tersedia dari GitPython. Dataset version, frekuensi, split, seed, dan run ID tetap tercatat.
- Benchmark tidak mempromosikan atau mengganti alias champion.

## 3. Profiling Serving API

Workload terdiri dari 2.000 request `GET /demand?ba=ID&limit=20` dengan empat worker klien dan RBAC viewer aktif.

### 3.1 Hasil Klien

| Metrik | Hasil |
|---|---:|
| Total request | 2.000 |
| Sukses / error | 2.000 / 0 |
| Durasi workload | 13,846 s |
| Throughput | 144,45 request/s |
| Latency rata-rata | 18,33 ms |
| Latency p50 | 16,37 ms |
| Latency p95 | 28,08 ms |
| Latency p99 | 39,11 ms |
| Latency maksimum | 279,45 ms |

### 3.2 Hasil Prometheus

| Metrik | Hasil | Catatan |
|---|---:|---|
| Latency p50 | 50,10 ms | Histogram bucket, rate window 2 menit |
| Latency p95 | 95,19 ms | Histogram bucket, rate window 2 menit |
| Throughput teramati | 18,71 request/s | Dirata-ratakan pada window 2 menit, termasuk waktu setelah burst |
| HTTP 5xx | Tidak ada seri | Tidak ada error server selama workload |

Perbedaan angka klien dan Prometheus berasal dari bucket histogram dan window rate yang lebih panjang daripada burst 13,8 detik. Angka klien digunakan sebagai latency workload, sedangkan Prometheus menjadi bukti observability.

### 3.3 Resource Saat Serving Load

| Container | Peak CPU | Peak RAM | Observasi |
|---|---:|---:|---|
| `serving-api` | 169,66% | 55,93 MiB | CPU-bound saat serialisasi dan RBAC/audit |
| `postgres-serving` | 186,03% | 58,62 MiB | Query berulang menjadi pasangan bottleneck API |
| `prometheus` | 0,21% | 64,88 MiB | Overhead monitoring rendah |

Tidak ada error pada 144,45 request/s. Pada empat worker, API dan PostgreSQL masing-masing memakai sekitar 1,7-1,9 logical CPU, sehingga peningkatan concurrency berikutnya kemungkinan dibatasi oleh pasangan API/database sebelum RAM.

## 4. Profiling Stream dan Inference

Pengujian menerbitkan 100 event `demand` valid dengan `source=f19_stream_benchmark` dan timestamp UTC saat uji ke Kafka. Consumer melakukan validasi, menyimpan Bronze, memanggil Inference API, lalu menyimpan prediksi. Seluruh event menghasilkan status `ok`; model cuaca tidak dipakai karena cakupan cuaca historis tidak mencukupi, sehingga inference memakai champion hourly tanpa cuaca.

| Metrik | Hasil |
|---|---:|
| Event diterbitkan | 100 |
| Waktu publish Kafka | 0,50 s |
| Event tersimpan | 100 `ok`, 0 fallback, 0 error |
| Processing span | 13,253 s |
| Throughput consumer + inference | 7,55 event/s |
| Inference latency rata-rata | 117,34 ms |
| Inference latency p50 | 97,81 ms |
| Inference latency p95 | 139,12 ms |
| Inference latency maksimum | 893,03 ms |
| Freshness event-to-prediction rata-rata | 8,20 s |
| Freshness p50 | 8,18 s |
| Freshness p95 | 13,84 s |
| Freshness maksimum | 14,43 s |
| Kafka consumer lag setelah uji | 0 |

Prometheus pada window 10 menit melaporkan p50 `/predict` 238,46 ms dan p95 473,85 ms. Nilai ini lebih tinggi daripada kolom `latency_ms` di database karena histogram HTTP mencakup seluruh request dan overhead middleware serta memakai window dan bucket agregat.

Freshness meningkat hampir linear dalam burst karena consumer meneruskan request inference secara serial. Ini adalah bottleneck stream utama. Untuk kebutuhan throughput lebih tinggi, pilihan perbaikannya adalah menambah partisi dan consumer, melakukan micro-batching, atau memisahkan forwarding inference dari commit Bronze dengan antrean terkontrol.

## 5. Profiling Batch Ingest

Batch ingest menjalankan dataset `all` dengan batch ID `f19_profile_1797695784`. Job membaca data historis lokal, menghitung checksum, menulis demand dan fuel generation, serta menghasilkan Parquet di MinIO.

| Metrik | Hasil |
|---|---:|
| Demand | 43.824 baris |
| Fuel generation | 43.824 baris |
| Total yang dilaporkan service | 87.648 baris |
| Durasi end-to-end request | 4,898 s |
| Throughput | 17.894,13 baris/s |
| Status | `success` |

Pengukuran ini mencakup ingest hingga penyimpanan Bronze/Parquet, bukan durasi DAG Bronze-Silver-Gold. Batch ID unik dipakai agar bukti run dapat ditelusuri tanpa menimpa objek benchmark sebelumnya.

## 6. Profiling Resource Platform

### 6.1 Snapshot Awal

| Container | CPU | RAM |
|---|---:|---:|
| Airflow webserver | 0,06% | 963,8 MiB |
| Kafka | 1,13% | 756,5 MiB |
| MLflow | 0,01% | 727,2 MiB |
| MinIO | 12,76% | 504,9 MiB |
| Airflow scheduler | 1,25% | 420,4 MiB |
| Trainer service idle | 0,11% | 295,2 MiB |
| Inference API | 0,16% | 223,8 MiB |

### 6.2 Snapshot Akhir Steady State

| Container | CPU | RAM |
|---|---:|---:|
| Airflow webserver | 0,08% | 628,9 MiB |
| Kafka | 1,37% | 639,2 MiB |
| MLflow | 6,48% | 482,4 MiB |
| Airflow scheduler | 1,87% | 379,5 MiB |
| MinIO | 0,24% | 276,6 MiB |
| Inference API | 7,48% | 214,8 MiB |
| Trainer service idle | 0,16% | 120,9 MiB |
| Serving API | 7,44% | 51,4 MiB |

### 6.3 Trainer di Bawah Beban

| Metrik | Peak |
|---|---:|
| CPU | 1.994,20% (~19,94 logical CPU) |
| RAM | 2.417,66 MiB |

Peak trainer melampaui estimasi compact 1-2 vCPU dan 1,0-1,5 GB pada ADR resource budget. Penyebabnya adalah Random Forest dan Extra Trees benchmark menggunakan `n_jobs=-1`; `OMP_NUM_THREADS=2` tidak membatasi worker joblib tree. Profil produksi tetap stabil karena training periodik, tetapi benchmark dapat berebut resource dengan serving pada host single-node.

Rekomendasi operasional:

1. Jalankan training di luar jam demo atau trafik tinggi.
2. Tambahkan batas `n_jobs` untuk benchmark atau CPU limit Compose jika dibutuhkan isolasi ketat.
3. Pertahankan guardrail ukuran model 50 MB.
4. Gunakan HistGradientBoosting ketika selisih akurasi kecil tetapi ukuran dan resource menjadi prioritas.
5. Pertahankan monitoring Kafka lag dan latency API saat training berjalan.

## 7. Kesimpulan F-19

| Area | Kesimpulan |
|---|---|
| Serving | Stabil pada burst 144,45 request/s tanpa error; CPU API dan PostgreSQL menjadi batas lebih awal daripada RAM |
| Stream | 7,55 event/s dengan lag akhir 0; forwarding inference serial menyebabkan freshness p95 13,84 s pada burst 100 event |
| Batch | Bronze ingest mencapai 17.894,13 baris/s untuk 87.648 baris |
| Model | Pemenang validation belum tentu pilihan produksi; Extra Trees hourly terlalu besar dan HistGB memberi trade-off generalisasi/ukuran lebih baik |
| Resource | Steady state berada dalam alokasi host, tetapi benchmark tree dapat memakai seluruh 20 logical CPU dan 2,36 GiB RAM |
| Monitoring | Seluruh 20 target tetap `up` setelah benchmark; tidak ada regresi health service |

F-19 dinyatakan **Verified** untuk profiling serving, stream freshness, batch throughput, benchmark model, resource usage, dan analisis trade-off. Screenshot Grafana, Prometheus, MLflow, dan `docker stats` tetap dapat ditambahkan ke laporan/PPT sebagai bukti visual tanpa mengubah hasil numerik di dokumen ini.

## 8. Perintah Reproduksi Ringkas

```powershell
$stack = @('--env-file', '.env', '-p', 'energy-intel-single-node', '-f', 'deploy/single-node/docker-compose.yml')

$frequencies = @('hourly', 'daily_avg', 'daily_peak', 'weekly_avg', 'weekly_peak')
foreach ($frequency in $frequencies) {
    docker compose @stack run --rm --no-deps `
      -e BENCHMARK_FREQ=$frequency -e OMP_NUM_THREADS=2 `
      trainer python -m app.benchmark
}

docker stats --no-stream
```

Query Prometheus utama:

```promql
histogram_quantile(0.50, sum by (instance, le) (rate(http_request_duration_seconds_bucket{job="application",handler="/demand"}[2m])))
histogram_quantile(0.95, sum by (instance, le) (rate(http_request_duration_seconds_bucket{job="application",handler="/demand"}[2m])))
sum by (consumergroup, topic) (kafka_consumergroup_lag{topic="demand"} >= 0)
```
