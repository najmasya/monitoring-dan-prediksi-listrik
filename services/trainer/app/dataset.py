import pandas as pd

from . import config, storage


def load_dataset():
    demand = storage.read_parquet(config.DEMAND_MART_KEY)
    features = storage.read_parquet(config.FEATURES_KEY)
    frame = features.merge(
        demand[["ba", "ts_utc", "demand_mwh"]],
        on=["ba", "ts_utc"],
        how="left",
        suffixes=("", "_mart"),
    )
    if "demand_mwh_mart" in frame.columns:
        frame["demand_mwh"] = frame["demand_mwh"].fillna(frame.pop("demand_mwh_mart"))
    frame["ts_utc"] = pd.to_datetime(frame["ts_utc"], utc=True)
    return frame.sort_values(["ba", "ts_utc"]).drop_duplicates(["ba", "ts_utc"]).reset_index(drop=True)


def load_daily_dataset():
    demand = storage.read_parquet(config.DEMAND_MART_KEY)
    demand["ts_utc"] = pd.to_datetime(demand["ts_utc"], utc=True)
    demand["date"] = demand["ts_utc"].dt.floor("D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(["mean", "count"])
        .reset_index()
        .rename(columns={"mean": "demand_daily"})
    )
    dates = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="D", tz="UTC")
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), dates], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).lt(24)
    frame = frame.loc[~incomplete].drop(columns=["count"])
    return frame.sort_values(["ba", "date"]).reset_index(drop=True)


def load_weekly_dataset():
    demand = storage.read_parquet(config.DEMAND_MART_KEY)
    demand["ts_utc"] = pd.to_datetime(demand["ts_utc"], utc=True)
    day = demand["ts_utc"].dt.floor("D")
    demand["date"] = day - pd.to_timedelta(day.dt.dayofweek, unit="D")
    grouped = (
        demand.groupby(["ba", "date"], sort=True)["demand_mwh"]
        .agg(["mean", "count"])
        .reset_index()
        .rename(columns={"mean": "demand_weekly"})
    )
    weeks = pd.date_range(grouped["date"].min(), grouped["date"].max(), freq="7D", tz="UTC")
    index = pd.MultiIndex.from_product([grouped["ba"].unique(), weeks], names=["ba", "date"])
    frame = grouped.set_index(["ba", "date"]).reindex(index).reset_index()
    incomplete = frame["count"].fillna(0).lt(160)
    frame = frame.loc[~incomplete].drop(columns=["count"])
    return frame.sort_values(["ba", "date"]).reset_index(drop=True)
