#!/usr/bin/env bash
set -euo pipefail
rand() { python3 -c "import secrets;print(secrets.token_urlsafe(24))"; }
fernet() { python3 -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"; }
echo "AIRFLOW_FERNET_KEY=$(fernet)"
echo "AIRFLOW_SECRET_KEY=$(rand)"
echo "JOB_RUNNER_TOKEN=$(rand)"
for k in MINIO_ROOT_PASSWORD MINIO_APP_SECRET_KEY AIRFLOW_DB_PASSWORD AIRFLOW_ADMIN_PASSWORD \
         MLFLOW_DB_PASSWORD SERVING_DB_ADMIN_PASSWORD SERVING_WRITER_PASSWORD SERVING_RO_PASSWORD; do
  echo "$k=$(rand)"
done
echo "# Catatan: token_urlsafe aman untuk URL; hindari karakter @ : / ? pada password DB buatan sendiri."
