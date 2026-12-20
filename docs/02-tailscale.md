# Setup Tailscale (Opsional — Hanya untuk Mode Multi-Node 4 Laptop)

> **Catatan:** Implementasi aktif saat ini menggunakan **Single-Node** (`deploy/single-node/docker-compose.yml`) pada `127.0.0.1` sehingga **tidak memerlukan Tailscale**. Panduan di bawah ini hanya digunakan jika stack dipecah ke 4 laptop terpisah (`deploy/node-*`).

1. Satu tailnet untuk 4 laptop. Install Tailscale di **host** (bukan di container):
   `tailscale up --advertise-tags=tag:node-a` (b/c/d untuk laptop lain).
   Tag membutuhkan `tagOwners` -> tempel `infra/tailscale/acl.hujson` di Admin Console > Access controls.
2. Catat IP: `tailscale ip -4` -> isi `NODE_*_TS_IP` di `.env`.
3. Compose mem-publish port ke `${NODE_X_TS_IP}:port`, jadi service **tidak** terbuka ke WiFi/LAN.
   - Tailscale harus sudah `up` sebelum `docker compose up`; jika tidak, bind ke IP gagal.
   - Windows/macOS (Docker Desktop): bind ke IP Tailscale biasanya bekerja; jika gagal, ganti ke
     `0.0.0.0` sementara dan andalkan ACL + firewall.
4. Pakai IP Tailscale (bukan MagicDNS) di dalam container agar resolusi DNS tidak bermasalah.
5. Uji: `make check-net NODE=<x>`. Jika FAIL: cek `tailscale status`, ACL, dan `docker compose ps`.
6. Laptop tidur = node mati. Matikan sleep saat demo, dan aktifkan "Key expiry disabled" untuk device tagged.

## Troubleshooting singkat
- Timeout ke port: ACL belum mengizinkan pair src->dst:port tersebut.
- `bind: cannot assign requested address`: IP di `.env` salah / Tailscale belum aktif.
- Consumer gagal ke Inference API: normal saat Node D belum hidup; consumer harus retry + backoff.
