import pandas as pd

TARGET = "demand_mwh"
BASE_FEATURES = [
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "month",
    "lag_1h",
    "lag_2h",
    "rolling_mean_24h",
    "rolling_std_24h",
]
OPTIONAL_FEATURES = ["lag_24h", "lag_168h"]


def build_features(frame):
    data = frame.copy()
    data["ts_utc"] = pd.to_datetime(data["ts_utc"], utc=True)
    data = data.sort_values(["ba", "ts_utc"]).reset_index(drop=True)
    grouped = data.groupby("ba", sort=False)["demand_mwh"]

    if "hour_of_day" not in data.columns:
        data["hour_of_day"] = data["ts_utc"].dt.hour
    if "day_of_week" not in data.columns:
        data["day_of_week"] = data["ts_utc"].dt.dayofweek
    if "is_weekend" not in data.columns:
        data["is_weekend"] = data["ts_utc"].dt.dayofweek.isin([5, 6]).astype(int)
    if "month" not in data.columns:
        data["month"] = data["ts_utc"].dt.month
    if "lag_1h" not in data.columns:
        data["lag_1h"] = grouped.shift(1)
    if "lag_2h" not in data.columns:
        data["lag_2h"] = grouped.shift(2)
    if "rolling_mean_24h" not in data.columns:
        data["rolling_mean_24h"] = grouped.transform(lambda s: s.shift(1).rolling(24, min_periods=1).mean())
    if "rolling_std_24h" not in data.columns:
        data["rolling_std_24h"] = grouped.transform(lambda s: s.shift(1).rolling(24, min_periods=2).std())
    return data


def select_features(frame, min_non_null=10):
    columns = [column for column in BASE_FEATURES if column in frame.columns]
    for column in OPTIONAL_FEATURES:
        if column in frame.columns and frame[column].notna().sum() >= min_non_null:
            columns.append(column)
    model_frame = frame.dropna(subset=columns + [TARGET]).reset_index(drop=True)
    return model_frame, columns
