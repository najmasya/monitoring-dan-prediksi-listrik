"""Koneksi PostgreSQL: 'primary' untuk tulis, 'replica' untuk baca."""
import os

import psycopg


def get_connection(kind: str = "primary") -> psycopg.Connection:
    key = "PG_PRIMARY_DSN" if kind == "primary" else "PG_REPLICA_DSN"
    return psycopg.connect(os.environ[key])
