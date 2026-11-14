#!/bin/sh
set -eu
mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
for b in "$LAKE_BUCKET" "$MLFLOW_BUCKET" "$DQ_BUCKET" "$QUARANTINE_BUCKET"; do
  mc mb --ignore-existing "local/$b"
done
# Service account aplikasi (readwrite) - aplikasi tidak memakai kredensial root
mc admin user add local "$MINIO_APP_ACCESS_KEY" "$MINIO_APP_SECRET_KEY" || true
mc admin policy attach local readwrite --user "$MINIO_APP_ACCESS_KEY" || true
echo "MinIO init selesai"
