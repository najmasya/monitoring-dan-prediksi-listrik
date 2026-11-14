#!/bin/bash
# Entrypoint replica: pg_basebackup dari primary saat volume masih kosong,
# lalu start sebagai hot standby (read-only).
set -euo pipefail
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

if [ -z "$(ls -A "$PGDATA" 2>/dev/null)" ]; then
  echo "[replica] data kosong -> pg_basebackup dari ${PRIMARY_HOST}"
  mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
  until pg_isready -h "$PRIMARY_HOST" -p 5432 -U "$POSTGRES_USER" >/dev/null 2>&1; do
    echo "[replica] menunggu primary..."; sleep 2
  done
  gosu postgres env PGPASSWORD="$REPLICATION_PASSWORD" \
    pg_basebackup -h "$PRIMARY_HOST" -p 5432 -U "$REPLICATION_USER" -D "$PGDATA" -X stream -P
  echo "primary_conninfo = 'host=${PRIMARY_HOST} port=5432 user=${REPLICATION_USER} password=${REPLICATION_PASSWORD} application_name=replica1'" >> "$PGDATA/postgresql.auto.conf"
  touch "$PGDATA/standby.signal"
  chown -R postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
fi

exec docker-entrypoint.sh "$@"
