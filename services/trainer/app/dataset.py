import pandas as pd

from . import config, storage


REQUIRED_COLUMNS = {"ba", "ts_utc", "demand_mwh"}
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
    demand["date"] = demand["ts_utc"].dt.floor("D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(["mean", "count"])
        .reset_index()
        .rename(columns={"mean": "demand_daily"})
    )
    if grouped.empty:
        raise ValueError("No demand rows available for daily aggregation")
    dates = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="D", tz="UTC")
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), dates], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).lt(24)
    frame["demand_daily"] = frame["demand_daily"].where(~incomplete)
    return (
        frame.drop(columns=["count"])
        .sort_values(["ba", "date"])
        .reset_index(drop=True)
    )


def load_weekly_dataset():
    demand = _load_demand_mart()
    day = demand["ts_utc"].dt.floor("D")
    demand["date"] = day - pd.to_timedelta(day.dt.dayofweek, unit="D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(["mean", "count"])
        .reset_index()
        .rename(columns={"mean": "demand_weekly"})
    )
    if grouped.empty:
        raise ValueError("No demand rows available for weekly aggregation")
    weeks = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="7D", tz="UTC")
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), weeks], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).lt(160)
    frame["demand_weekly"] = frame["demand_weekly"].where(~incomplete)
    return (
        frame.drop(columns=["count"])
        .sort_values(["ba", "date"])
        .reset_index(drop=True)
    )
