from __future__ import annotations

from typing import Any, Sequence

import psycopg
from psycopg.rows import dict_row

from .config import Settings, get_settings


def _conninfo(settings: Settings) -> str:
    return (
        f"host={settings.pg_host} port={settings.pg_port} dbname={settings.pg_db} "
        f"user={settings.pg_user} password={settings.pg_password} connect_timeout=3"
    )


def query_all(
    sql: str,
    params: Sequence[Any] = (),
    settings: Settings | None = None,
) -> list[dict[str, Any]]:
    settings = settings or get_settings()
    with psycopg.connect(_conninfo(settings), row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())


def query_one(
    sql: str,
    params: Sequence[Any] = (),
    settings: Settings | None = None,
) -> dict[str, Any] | None:
    rows = query_all(sql, params, settings)
    return rows[0] if rows else None


def ping(settings: Settings | None = None) -> bool:
    settings = settings or get_settings()
    try:
        with psycopg.connect(_conninfo(settings), connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return True
    except Exception:  # noqa: BLE001
        return False
