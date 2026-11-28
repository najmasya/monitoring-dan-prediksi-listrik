#!/usr/bin/env bash
# Cek dependensi lintas laptop untuk Node D (Laptop 4 - Serve).
# Memakai IP Tailscale asli dari .env.
# Pemakaian: bash infra/scripts/check-serving-deps.sh
set -uo pipefail

if [ ! -f ./.env ]; then
  echo "ERROR: .env tidak ditemukan. Salin dari .env.example dulu." >&2
  exit 2
fi
set -a; . ./.env; set +a

fail=0

tcp() {
  local name="$1" host="$2" port="$3"
  if timeout 3 bash -c "</dev/tcp/$host/$port" 2>/dev/null; then
    echo "OK    $name  $host:$port"
  else
    echo "FAIL  $name  $host:$port"; fail=1
  fi
}

http() {
  local name="$1" url="$2"
  if curl -fsS --max-time 4 "$url" >/dev/null 2>&1; then
    echo "OK    $name  $url"
  else
    echo "FAIL  $name  $url"; fail=1
  fi
}

# Catatan ACL: Node D hanya initiatif koneksi ke C:5000 (MLflow).
# A:8081 & B:8080 diuji sebagai akses member/demo (bukan dependency Node D).
# Koneksi A->D:8000 dan B->D:5432 bersifat masuk (inbound), tidak bisa diuji
# dari sisi D; verifikasi saat demo ketika Node A/B benar-benar menembak.
echo "== Node lain (Laptop 4 -> 1/2/3) =="
tcp "MLflow Champion (C:5000)"   "$NODE_C_TS_IP" 5000
tcp "Airflow UI demo (B:8080)"   "$NODE_B_TS_IP" 8080
tcp "Batch ingest demo(A:8081)"  "$NODE_A_TS_IP" 8081

echo "== Service lokal Node D (via IP Tailscale) =="
http "inference-api (D:8000)" "http://${NODE_D_TS_IP}:8000/health"
http "serving-api   (D:8001)" "http://${NODE_D_TS_IP}:8001/health"
http "dashboard     (D:8501)" "http://${NODE_D_TS_IP}:8501/_stcore/health"

echo "== Postgres serving lokal =="
if docker compose --env-file .env -f deploy/node-d-serve/docker-compose.yml \
     exec -T postgres-serving pg_isready -U "$SERVING_DB_ADMIN_USER" -d "$SERVING_DB_NAME" >/dev/null 2>&1; then
  echo "OK    postgres-serving"
else
  echo "FAIL  postgres-serving (container belum jalan?)"; fail=1
fi

echo
if [ "$fail" -eq 0 ]; then
  echo "SEMUA OK"
else
  echo "ADA YANG FAIL — cek tailscale status, ACL, dan 'make ps NODE=d'." >&2
fi
exit "$fail"
