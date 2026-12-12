-- Weather stream tables (13 Indonesian regional cities + BPS-weighted national aggregate)
CREATE TABLE IF NOT EXISTS stream.weather_national (
  event_id                 TEXT PRIMARY KEY,
  observed_at              TIMESTAMPTZ NOT NULL,
  zone                     TEXT NOT NULL DEFAULT 'ID',
  avg_temperature          DOUBLE PRECISION,
  avg_apparent_temperature DOUBLE PRECISION,
  avg_humidity             DOUBLE PRECISION,
  avg_shortwave_radiation  DOUBLE PRECISION,
  avg_cloud_cover          DOUBLE PRECISION,
  avg_wind_speed           DOUBLE PRECISION,
  avg_precipitation        DOUBLE PRECISION,
  national_weather_factor  DOUBLE PRECISION,
  solar_potential          DOUBLE PRECISION,
  wind_potential           DOUBLE PRECISION,
  cities_ok                INTEGER,
  cities_total             INTEGER,
  ingested_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_weather_national_at ON stream.weather_national (observed_at DESC);

CREATE TABLE IF NOT EXISTS stream.weather_city (
  location                 TEXT NOT NULL,
  observed_at              TIMESTAMPTZ NOT NULL,
  location_name            TEXT,
  national_weight          DOUBLE PRECISION,
  temperature_2m           DOUBLE PRECISION,
  apparent_temperature     DOUBLE PRECISION,
  relative_humidity_2m     DOUBLE PRECISION,
  shortwave_radiation      DOUBLE PRECISION,
  cloud_cover              DOUBLE PRECISION,
  wind_speed_10m           DOUBLE PRECISION,
  precipitation            DOUBLE PRECISION,
  weather_factor           DOUBLE PRECISION,
  solar_potential          DOUBLE PRECISION,
  wind_potential           DOUBLE PRECISION,
  is_day                   BOOLEAN,
  ingested_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (location, observed_at)
);
CREATE INDEX IF NOT EXISTS ix_weather_city_at ON stream.weather_city (observed_at DESC);

GRANT ALL ON stream.weather_national, stream.weather_city TO app_writer;
GRANT SELECT ON stream.weather_national, stream.weather_city TO serving_ro;
