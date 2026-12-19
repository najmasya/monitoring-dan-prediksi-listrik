# Panduan Menjalankan Node A: Live Streaming

Panduan ini menjalankan producer Node A dalam mode **live**: Node A meminta endpoint
Electricity Maps `power-breakdown/latest` untuk zone yang dikonfigurasi, lalu mengirim event
`demand`, `generation`, dan `fuel_generation` ke Kafka. Producer memeriksa endpoint setiap
60 detik secara default dan hanya mengirim lagi saat timestamp observasi berubah. Jika API
memperbarui data per jam, hasilnya satu rangkaian event untuk setiap timestamp jam yang tersedia,
bukan satu event per menit.

> `latest` berarti data observasi terbaru yang tersedia dari API, tidak menjamin data tepat pada
> detik jam berganti. Waktu dan jeda publikasi mengikuti ketersediaan Electricity Maps untuk zone
> dan akun API Anda.

## 1. Prasyarat

Pastikan hal berikut tersedia:

- Docker Desktop berjalan dan `docker compose version` berhasil.
- Tailscale aktif pada laptop Node A, B, dan D.
- Node B (MinIO) dan Node D (Inference API) sudah dijalankan untuk pengujian lintas-node penuh.
  Producer ke Kafka tetap dapat berjalan tanpa keduanya, tetapi penyimpanan Bronze dan prediksi
  downstream belum dapat diverifikasi.
- API key Electricity Maps yang aktif dan memiliki akses ke endpoint serta zone yang dipilih.
- Port Tailscale Node B `9000` dan Node D `8000` dapat diakses dari Node A.

Ambil IP Tailscale pada tiap laptop dengan:

```powershell
tailscale ip -4
```

## 2. Siapkan konfigurasi Node A

Buka PowerShell pada direktori root repository. Jika `.env` belum ada, buat salinan template
tanpa menimpa konfigurasi yang mungkin sudah ada:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

Isi atau periksa nilai berikut di `.env`:

```dotenv
NODE_A_TS_IP=<IP-Tailscale-Node-A>
NODE_B_TS_IP=<IP-Tailscale-Node-B>
NODE_D_TS_IP=<IP-Tailscale-Node-D>

ELECTRICITY_MAPS_API_KEY=<API-key-Anda>
ELECTRICITY_MAPS_BASE_URL=https://api.electricitymaps.com/v3
ELECTRICITY_MAPS_ZONE=ID
INGESTION_MODE=live

KAFKA_BOOTSTRAP=kafka:9092
```

Jangan menambahkan tanda kurung sudut pada nilai sebenarnya. Pertahankan nilai MinIO dan Kafka
lainnya yang sudah disepakati dengan tim. `.env` diabaikan oleh Git; jangan kirim API key ke chat
atau commit file ini.

Mode `live` penting: template `.env.example` memakai `INGESTION_MODE=replay` agar pengujian offline
tidak memerlukan API key. Ubah nilai lokal `.env` menjadi `live` untuk pengambilan data terbaru.

## 3. Validasi konfigurasi dan jaringan

Pastikan Compose membaca konfigurasi tanpa error:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml config -q
```

Jika Tailscale dan Node B/D sudah aktif, uji konektivitas yang disediakan repo:

```powershell
make check-net NODE=a
```

Jika `make` tidak tersedia di Windows, periksa koneksi dari PowerShell:

```powershell
Test-NetConnection <IP-Tailscale-Node-B> -Port 9000
Test-NetConnection <IP-Tailscale-Node-D> -Port 8000
```

Ganti placeholder dengan IP yang sebenarnya.

## 4. Jalankan Node A

Jalankan broker, buat topic, dan mulai layanan producer/consumer/batch-ingest:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml up -d --build
```

Periksa status:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml ps
```

`kafka`, `producer`, `consumer`, dan `batch-ingest` seharusnya berstatus `Up`; `kafka-init`
seharusnya selesai dengan exit code `0`.

## 5. Verifikasi bahwa data live masuk

Ikuti log producer dan consumer:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml logs -f --tail=100 producer consumer
```

Log producer yang diharapkan mencakup koneksi ke endpoint Electricity Maps dan baris seperti
`Event live berhasil dipublikasikan` dengan timestamp observasi. Consumer seharusnya mencatat
event yang diproses. Tekan `Ctrl+C` untuk berhenti mengikuti log saja; layanan tetap berjalan.

Periksa topic Kafka:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Daftar minimal harus memuat `demand`, `generation`, `fuel_generation`, dan `dlq`. Untuk melihat
beberapa event demand yang tersedia:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic demand --from-beginning --max-messages 3 --property print.key=true
```

Periksa bahwa key-nya zone (misalnya `ID`), `stream_type` adalah `live_telemetry`, `event_time`
adalah timestamp observasi, dan `data.total_load_mw` berisi demand dalam MW.

Consumer menyimpan event lokal di `data/raw/stream/` dan mencoba mengirim Bronze ke MinIO. Untuk
memastikan alur lintas-node selesai, cek log consumer untuk event yang diproses dan pastikan
Node B/MinIO serta Node D/Inferences API dapat dijangkau. Healthcheck producer hanya membuktikan
proses hidup; log event dan keberadaan data di tujuan adalah bukti yang lebih kuat.

## 6. Perilaku polling dan batasan data per jam

- Interval polling default live adalah **60 detik**. Ini membantu mengambil pembaruan tidak lama
  setelah tersedia; API tidak dipanggil hanya sekali per jam.
- Producer membandingkan `datetime`/`updatedAt` dengan observasi sebelumnya. Timestamp yang sama
  tidak dipublikasikan berulang kali.
- Saat API gagal sementara, producer mencatat error dan mencoba lagi pada polling berikutnya.
- Jika timestamp tetap sama selama beberapa polling, itu normal: endpoint belum menerbitkan
  observasi baru. Ini bukan bukti producer berhenti.
- Producer memakai `powerConsumptionTotal` untuk demand. Jika data demand atau timestamp tidak
  ada pada respons API, polling tersebut gagal dengan pesan log; nilai generation tidak akan
  dipakai sebagai demand.
- API key, entitlement/kuota akun, zone yang didukung, serta ketersediaan jaringan/API harus
  diverifikasi menggunakan akun dan jaringan Anda. Tes otomatis memakai mock dan tidak menguji
  kredensial/API sungguhan.

## 7. Troubleshooting

| Gejala | Yang perlu diperiksa |
|---|---|
| `401` atau `403` dari API | API key, entitlement akun, zone `ID`, serta akses endpoint yang digunakan. Jangan menaruh token ke log/chat. |
| `429` | Batas kuota/rate limit API; tunggu dan lihat apakah polling berikutnya berhasil. |
| Tidak ada log event live | Pastikan `.env` memuat `INGESTION_MODE=live`; lihat error API di log producer. |
| Timestamp tidak berubah | Bisa berarti API belum menerbitkan jam observasi baru; periksa `datetime`/`updatedAt` di log respons secara aman dan tunggu polling berikutnya. |
| Kafka tidak sehat atau topic kosong | Periksa `docker compose ps`, log `kafka`/`kafka-init`, dan koneksi producer ke `kafka:9092`. |
| Bronze tidak muncul di MinIO | Periksa Node B, IP/port `9000`, kredensial aplikasi MinIO, serta log consumer. Data lokal di `data/raw/stream/` dapat membantu membedakan masalah Kafka dari masalah MinIO. |
| Prediksi tidak sampai ke Node D | Periksa Node D, IP/port `8000`, log consumer, dan ketersediaan endpoint `/predict`. |

Untuk berhenti dengan aman tanpa menghapus volume Kafka:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml stop
```

Untuk menyalakan kembali:

```powershell
docker compose --env-file .env -f deploy/node-a-ingest/docker-compose.yml start
```

Jangan gunakan `down -v` jika data broker masih ingin dipertahankan.
