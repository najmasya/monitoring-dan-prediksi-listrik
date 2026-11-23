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
