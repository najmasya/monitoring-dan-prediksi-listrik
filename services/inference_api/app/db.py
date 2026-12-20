from __future__ import annotations

from datetime import datetime, timedelta, timezone

from .config import Settings, get_settings


def _conninfo(settings: Settings) -> str:
    return (
        f"host={settings.pg_host} port={settings.pg_port} dbname={settings.pg_db} "
        f"user={settings.pg_user} password={settings.pg_password} connect_timeout=3"
    )


def upsert_live_demand(
    ba: str,
    observed_at: datetime,
    demand_mw: float,
    settings: Settings | None = None,
) -> None:
    """Commit the hourly observation before the predictor reads history."""
    import psycopg

    settings = settings or get_settings()
    observed_at = observed_at.astimezone(timezone.utc)
    hour = observed_at.replace(minute=0, second=0, microsecond=0)
    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute(
                """
                INSERT INTO serving.demand_hourly (ba, ts_utc, demand_mwh, live_observed_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (ba, ts_utc) DO UPDATE SET
                    demand_mwh = EXCLUDED.demand_mwh,
                    live_observed_at = EXCLUDED.live_observed_at
                WHERE serving.demand_hourly.live_observed_at IS NULL
                   OR serving.demand_hourly.live_observed_at < EXCLUDED.live_observed_at
                """,
                (ba, hour, demand_mw, observed_at),
            )


def load_demand_history(
    ba: str,
    before_ts: datetime,
    hours: int = 220,
    settings: Settings | None = None,
) -> list[tuple[datetime, float]]:
    import psycopg

    settings = settings or get_settings()
    start_ts = before_ts - timedelta(hours=hours)
    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ts_utc, demand_mwh
                FROM serving.demand_hourly
                WHERE ba = %s AND ts_utc >= %s AND ts_utc <= %s
                ORDER BY ts_utc
                """,
                (ba, start_ts, before_ts),
            )
            return [(row[0], float(row[1])) for row in cur.fetchall() if row[1] is not None]


def insert_prediction(
    input_record_id: str,
    model_version: str,
    value: float | None,
    status: str,
    event_ts: datetime | None = None,
    target_ts: datetime | None = None,
    input_value: float | None = None,
    latency_ms: float | None = None,
    error_message: str | None = None,
    settings: Settings | None = None,
) -> None:
    import psycopg

    settings = settings or get_settings()
    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stream.fact_prediction
                    (input_record_id, model_version, value, status, event_ts,
                     target_ts, input_value, latency_ms, error_message)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (input_record_id, model_version) DO UPDATE SET
                    value = EXCLUDED.value,
                    status = EXCLUDED.status,
                    event_ts = EXCLUDED.event_ts,
                    target_ts = EXCLUDED.target_ts,
                    input_value = EXCLUDED.input_value,
                    latency_ms = EXCLUDED.latency_ms,
                    error_message = EXCLUDED.error_message,
                    updated_at = now()
                """,
                (
                    input_record_id,
                    model_version,
                    value,
                    status,
                    event_ts,
                    target_ts,
                    input_value,
                    latency_ms,
                    error_message,
                ),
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


def table_columns(table: str, settings: Settings | None = None) -> set[str]:
    import psycopg

    settings = settings or get_settings()
    schema, name = table.split(".", 1)
    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                """,
                (schema, name),
            )
            return {row[0] for row in cur.fetchall()}


def insert_weather_national(event: dict, settings: Settings | None = None) -> None:
    import psycopg

    settings = settings or get_settings()
    data = event.get("data") or {}
    renew = data.get("renewable_potential") or {}
    observed_at = data.get("timestamp") or event.get("event_time")
    cities_ok = len(data.get("successful_locations") or [])
    cities_total = int(data.get("total_locations") or cities_ok)

    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stream.weather_national (
                    event_id, observed_at, zone,
                    avg_temperature, avg_apparent_temperature, avg_humidity,
                    avg_shortwave_radiation, avg_cloud_cover, avg_wind_speed,
                    avg_precipitation, national_weather_factor,
                    solar_potential, wind_potential, cities_ok, cities_total
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO UPDATE SET
                    observed_at = EXCLUDED.observed_at,
                    avg_temperature = EXCLUDED.avg_temperature,
                    avg_apparent_temperature = EXCLUDED.avg_apparent_temperature,
                    avg_humidity = EXCLUDED.avg_humidity,
                    avg_shortwave_radiation = EXCLUDED.avg_shortwave_radiation,
                    avg_cloud_cover = EXCLUDED.avg_cloud_cover,
                    avg_wind_speed = EXCLUDED.avg_wind_speed,
                    avg_precipitation = EXCLUDED.avg_precipitation,
                    national_weather_factor = EXCLUDED.national_weather_factor,
                    solar_potential = EXCLUDED.solar_potential,
                    wind_potential = EXCLUDED.wind_potential,
                    cities_ok = EXCLUDED.cities_ok,
                    cities_total = EXCLUDED.cities_total
                """,
                (
                    str(event.get("event_id") or f"national:{observed_at}"),
                    observed_at,
                    str(data.get("zone") or "ID"),
                    data.get("avg_temperature"),
                    data.get("avg_apparent_temperature"),
                    data.get("avg_humidity"),
                    data.get("avg_shortwave_radiation"),
                    data.get("avg_cloud_cover"),
                    data.get("avg_wind_speed"),
                    data.get("avg_precipitation"),
                    data.get("national_weather_factor"),
                    renew.get("solar_potential"),
                    renew.get("wind_potential"),
                    cities_ok,
                    cities_total,
                ),
            )
        conn.commit()


def insert_weather_city(event: dict, settings: Settings | None = None) -> None:
    import psycopg

    settings = settings or get_settings()
    data = event.get("data") or {}
    observed_at = data.get("timestamp") or event.get("event_time")
    location = str(data.get("location") or event.get("partition_key") or "unknown")

    with psycopg.connect(_conninfo(settings)) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO stream.weather_city (
                    location, observed_at, location_name, national_weight,
                    temperature_2m, apparent_temperature, relative_humidity_2m,
                    shortwave_radiation, cloud_cover, wind_speed_10m,
                    precipitation, weather_factor, solar_potential,
                    wind_potential, is_day
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (location, observed_at) DO UPDATE SET
                    temperature_2m = EXCLUDED.temperature_2m,
                    apparent_temperature = EXCLUDED.apparent_temperature,
                    relative_humidity_2m = EXCLUDED.relative_humidity_2m,
                    shortwave_radiation = EXCLUDED.shortwave_radiation,
                    cloud_cover = EXCLUDED.cloud_cover,
                    wind_speed_10m = EXCLUDED.wind_speed_10m,
                    precipitation = EXCLUDED.precipitation,
                    weather_factor = EXCLUDED.weather_factor,
                    solar_potential = EXCLUDED.solar_potential,
                    wind_potential = EXCLUDED.wind_potential,
                    is_day = EXCLUDED.is_day
                """,
                (
                    location,
                    observed_at,
                    data.get("location_name"),
                    data.get("national_weight"),
                    data.get("temperature_2m"),
                    data.get("apparent_temperature"),
                    data.get("relative_humidity_2m"),
                    data.get("shortwave_radiation"),
                    data.get("cloud_cover"),
                    data.get("wind_speed_10m"),
                    data.get("precipitation"),
                    data.get("weather_factor"),
                    data.get("solar_potential"),
                    data.get("wind_potential"),
                    data.get("is_day"),
                ),
            )
        conn.commit()
