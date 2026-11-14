#!/bin/bash
# Dijalankan sekali saat primary pertama kali dibuat.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  -- Replikasi
  CREATE ROLE ${REPLICATION_USER} WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
  -- Role read-only untuk FastAPI
  CREATE ROLE ${API_DB_USER} WITH LOGIN PASSWORD '${API_DB_PASSWORD}';
  -- Database terpisah untuk Prefect & MLflow
  CREATE ROLE prefect WITH LOGIN PASSWORD '${PREFECT_DB_PASSWORD}';
  CREATE ROLE mlflow  WITH LOGIN PASSWORD '${MLFLOW_DB_PASSWORD}';
  CREATE DATABASE prefect OWNER prefect;
  CREATE DATABASE mlflow  OWNER mlflow;
EOSQL

# Izinkan koneksi replikasi dari network Docker
echo "host replication ${REPLICATION_USER} all scram-sha-256" >> "$PGDATA/pg_hba.conf"
