import re
import numpy as np
import pandas as pd

from . import config, storage


REQUIRED_COLUMNS = {"ba", "ts_utc", "demand_mwh"}
WIB = "Asia/Jakarta"
TARGET_PROVENANCE = {
    "source": "Electricity Maps total-load/past-range",
    "is_estimated": True,
    "estimation_method": "GENERAL_PURPOSE_ZONE_MODEL",
    "tag": "electricity_maps_estimated",
}


def _load_demand_mart():
    frame = storage.read_parquet(config.DEMAND_MART_KEY)
    missing = REQUIRED_COLUMNS - set(frame.columns)
    if missing:
        raise ValueError(f"Demand mart is missing required columns: {sorted(missing)}")
    if frame.empty:
        raise ValueError("Demand mart is empty")
    frame = frame.copy()
    frame["ts_utc"] = pd.to_datetime(frame["ts_utc"], utc=True)
    frame["demand_mwh"] = pd.to_numeric(frame["demand_mwh"], errors="raise")
    return frame


def load_dataset():
    frame = _load_demand_mart()
    return (
        frame.sort_values(["ba", "ts_utc"])
        .drop_duplicates(["ba", "ts_utc"])
        .reset_index(drop=True)
    )


def load_daily_dataset():
    demand = _load_demand_mart()
    demand = demand.drop_duplicates(["ba", "ts_utc"])
    demand["date"] = demand["ts_utc"].dt.tz_convert(WIB).dt.floor("D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(avg_demand_mw="mean", peak_demand_mw="max", count="count")
        .reset_index()
    )
    if grouped.empty:
        raise ValueError("No demand rows available for daily aggregation")
    dates = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="D", tz=WIB)
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), dates], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).ne(24)
    for column in ("avg_demand_mw", "peak_demand_mw"):
        frame[column] = frame[column].where(~incomplete)
    frame["total_energy_mwh"] = frame["avg_demand_mw"] * 24.0
    return (
        frame.drop(columns=["count"])
        .sort_values(["ba", "date"])
        .reset_index(drop=True)
    )


def load_weekly_dataset():
    demand = _load_demand_mart()
    demand = demand.drop_duplicates(["ba", "ts_utc"])
    day = demand["ts_utc"].dt.tz_convert(WIB).dt.floor("D")
    demand["date"] = day - pd.to_timedelta(day.dt.dayofweek, unit="D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(avg_demand_mw="mean", peak_demand_mw="max", count="count")
        .reset_index()
    )
    if grouped.empty:
        raise ValueError("No demand rows available for weekly aggregation")
    weeks = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="7D", tz=WIB)
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), weeks], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).ne(168)
    for column in ("avg_demand_mw", "peak_demand_mw"):
        frame[column] = frame[column].where(~incomplete)
    frame["total_energy_mwh"] = frame["avg_demand_mw"] * 168.0
    return (
        frame.drop(columns=["count"])
        .sort_values(["ba", "date"])
        .reset_index(drop=True)
    )



WEATHER_GOLD_PREFIX = "gold/batch/features/weather_demand_hourly/zone=ID/"
WEATHER_MONTHLY_PARTITION = re.compile(
    re.escape(WEATHER_GOLD_PREFIX) + r"month=[0-9]{4}-(0[1-9]|1[0-2])/data\.parquet"
)
WEATHER_METRICS = ("temperature_2m", "relative_humidity_2m", "precipitation")
MIN_WEATHER_COVERAGE = 0.8


def load_weather_mart():
    """Load monthly Gold weather partitions for ID and filter by coverage."""
    pages = (
        storage.get_client()
        .get_paginator("list_objects_v2")
        .paginate(Bucket=config.LAKE_BUCKET, Prefix=WEATHER_GOLD_PREFIX)
    )
    keys = sorted(
        item["Key"]
        for page in pages
        for item in page.get("Contents", [])
        if WEATHER_MONTHLY_PARTITION.fullmatch(item["Key"])
    )
    if not keys:
        raise ValueError(
            f"No Gold weather partitions under s3://{config.LAKE_BUCKET}/{WEATHER_GOLD_PREFIX}"
        )
    required = ["zone", "datetime"] + [
        column
        for metric in WEATHER_METRICS
        for column in (metric, f"{metric}_coverage")
    ]
    partitions = []
    for key in keys:
        frame = storage.read_parquet(key)
        missing = set(required) - set(frame.columns)
        if missing:
            raise ValueError(
                f"Gold weather partition {key} is missing columns: {sorted(missing)}"
            )
        partitions.append(frame[required])
    weather = pd.concat(partitions, ignore_index=True)
    weather["datetime"] = pd.to_datetime(weather["datetime"], utc=True)
    return (
        weather.sort_values("datetime")
        .drop_duplicates(["zone", "datetime"])
        .reset_index(drop=True)
    )


def _eligible_weather_series(weather, metric):
    coverage = f"{metric}_coverage"
    valid = weather.loc[
        np.isfinite(weather[metric])
        & np.isfinite(weather[coverage])
        & weather[coverage].ge(MIN_WEATHER_COVERAGE)
    ]
    return valid.set_index("datetime")[metric]


def attach_hourly_weather(frame, weather=None):
    """Attach 24h-lagged hourly weather features onto an hourly demand frame."""
    weather = load_weather_mart() if weather is None else weather.copy()
    weather["datetime"] = pd.to_datetime(weather["datetime"], utc=True)
    data = frame.copy()
    source_hours = pd.to_datetime(data["ts_utc"], utc=True) - pd.Timedelta(hours=24)
    for metric in WEATHER_METRICS:
        eligible = _eligible_weather_series(weather, metric)
        data[f"{metric}_lag_24h"] = source_hours.map(eligible)
    return data


def attach_daily_weather(frame, weather=None):
    """Attach 1-day-lagged daily aggregated weather features onto a daily frame."""
    weather = load_weather_mart() if weather is None else weather.copy()
    weather["datetime"] = pd.to_datetime(weather["datetime"], utc=True)
    weather["date"] = weather["datetime"].dt.tz_convert(WIB).dt.floor("D")
    daily_series = {}
    for metric in WEATHER_METRICS:
        eligible = weather.loc[
            np.isfinite(weather[metric])
            & np.isfinite(weather[f"{metric}_coverage"])
            & weather[f"{metric}_coverage"].ge(MIN_WEATHER_COVERAGE)
        ]
        agg = "sum" if metric == "precipitation" else "mean"
        grouped = eligible.groupby("date", sort=True)[metric].agg(agg)
        daily_series[metric] = grouped
    data = frame.copy()
    dates = pd.to_datetime(data["date"])
    if dates.dt.tz is None:
        dates = dates.dt.tz_localize(WIB)
    else:
        dates = dates.dt.tz_convert(WIB)
    source_days = dates - pd.Timedelta(days=1)
    for metric in WEATHER_METRICS:
        data[f"{metric}_lag_1d"] = source_days.map(daily_series[metric])
    return data


def attach_weekly_weather(frame, weather=None):
    """Attach 1-week-lagged weekly aggregated weather features onto a weekly frame."""
    weather = load_weather_mart() if weather is None else weather.copy()
    weather["datetime"] = pd.to_datetime(weather["datetime"], utc=True)
    day = weather["datetime"].dt.tz_convert(WIB).dt.floor("D")
    weather["date"] = day - pd.to_timedelta(day.dt.day_of_week, unit="D")
    weekly_series = {}
    for metric in WEATHER_METRICS:
        eligible = weather.loc[
            np.isfinite(weather[metric])
            & np.isfinite(weather[f"{metric}_coverage"])
            & weather[f"{metric}_coverage"].ge(MIN_WEATHER_COVERAGE)
        ]
        agg = "sum" if metric == "precipitation" else "mean"
        grouped = eligible.groupby("date", sort=True)[metric].agg(agg)
        weekly_series[metric] = grouped
    data = frame.copy()
    dates = pd.to_datetime(data["date"])
    if dates.dt.tz is None:
        dates = dates.dt.tz_localize(WIB)
    else:
        dates = dates.dt.tz_convert(WIB)
    source_weeks = dates - pd.Timedelta(days=7)
    for metric in WEATHER_METRICS:
        data[f"{metric}_lag_1w"] = source_weeks.map(weekly_series[metric])
    return data
