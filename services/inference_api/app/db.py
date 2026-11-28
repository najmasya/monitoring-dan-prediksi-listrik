from __future__ import annotations

from .config import Settings, get_settings


def _conninfo(settings: Settings) -> str:
    return (
        f"host={settings.pg_host} port={settings.pg_port} dbname={settings.pg_db} "
        f"user={settings.pg_user} password={settings.pg_password} connect_timeout=3"
    )


def insert_prediction(
    input_record_id: str,
    model_version: str,
    value: float | None,
    status: str,
    settings: Settings | None = None,
) -> None:
    """Tulis satu baris ke ``stream.fact_prediction`` (idempotent)."""
    import psycopg

    settings = settings or get_settings()
    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stream.fact_prediction
                    (input_record_id, model_version, value, status)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (input_record_id, model_version) DO NOTHING
                """,
                (input_record_id, model_version, value, status),
            )
        conn.commit()


def ping(settings: Settings | None = None) -> bool:
    import psycopg

    settings = settings or get_settings()
    try:
        with psycopg.connect(_conninfo(settings)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return True
    except Exception:  # noqa: BLE001
        return False
