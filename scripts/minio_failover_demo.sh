#!/usr/bin/env bash
# Demo toleransi kegagalan MinIO (erasure coding 4 drive, EC 2+2):
#   1 node mati -> baca & tulis tetap OK
#   2 node mati -> baca OK, tulis gagal (write quorum = 3)
set -uo pipefail
mc_exec() {
  docker compose exec -T minio1 sh -c \
    "mc alias set lb http://minio-lb:9000 \$MINIO_ROOT_USER \$MINIO_ROOT_PASSWORD >/dev/null && $*"
}
echo "== 1. Kondisi normal: tulis & baca =="
mc_exec "echo data-normal | mc pipe lb/gold/_failover.txt && mc cat lb/gold/_failover.txt"

echo "== 2. Matikan minio4 (1 node) =="
docker compose stop minio4
mc_exec "mc cat lb/gold/_failover.txt" && echo "[OK] baca berhasil"
mc_exec "echo tulis-saat-1-down | mc pipe lb/gold/_failover2.txt" && echo "[OK] tulis berhasil"

echo "== 3. Matikan minio3 (2 node) =="
docker compose stop minio3
mc_exec "mc cat lb/gold/_failover.txt" && echo "[OK] baca masih berhasil"
mc_exec "echo tulis-saat-2-down | mc pipe lb/gold/_failover3.txt" && echo "[?] tulis berhasil" || echo "[EXPECTED] tulis gagal (quorum hilang)"

echo "== 4. Pulihkan node =="
docker compose start minio3 minio4
sleep 15
mc_exec "mc admin heal lb --recursive 2>/dev/null; mc ls lb/gold"
