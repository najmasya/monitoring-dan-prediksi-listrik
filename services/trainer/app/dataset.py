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
