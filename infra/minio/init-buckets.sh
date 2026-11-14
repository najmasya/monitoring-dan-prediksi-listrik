#!/bin/sh
set -eu

echo "[minio-init] menunggu Silo..."

until mc alias set lb http://minio-lb:9000 \
  "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  sleep 2
done

echo "[minio-init] membuat bucket..."

for b in $MINIO_BUCKETS; do
  mc mb --ignore-existing "lb/$b"
done

echo "[minio-init] membuat user aplikasi..."

if ! mc admin user info lb "$MINIO_APP_ACCESS_KEY" >/dev/null 2>&1; then
  mc admin user add lb \
    "$MINIO_APP_ACCESS_KEY" \
    "$MINIO_APP_SECRET_KEY"
fi

mc admin policy attach lb readwrite \
  --user "$MINIO_APP_ACCESS_KEY"

echo "[minio-init] bucket tersedia:"
mc ls lb

echo "[minio-init] selesai."