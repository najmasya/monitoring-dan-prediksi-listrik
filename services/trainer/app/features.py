import numpy as np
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


DAILY_TARGET = "demand_daily"
DAILY_BASE_FEATURES = [
    "dow_sin",
    "dow_cos",
    "month_sin",
    "month_cos",
    "doy_sin",
    "doy_cos",
    "trend",
    "lag_1d",
    "lag_7d",
    "lag_14d",
    "lag_30d",
    "rolling_mean_7d",
    "rolling_mean_30d",
    "rolling_std_7d",
]


def build_daily_features(frame):
    data = frame.copy()
    data["date"] = pd.to_datetime(data["date"], utc=True)
    data = data.sort_values(["ba", "date"]).reset_index(drop=True)
    grouped = data.groupby("ba", sort=False)["demand_daily"]
    for lag in (1, 7, 14, 30):
        column = f"lag_{lag}d"
        if column not in data.columns:
            data[column] = grouped.shift(lag)
    if "rolling_mean_7d" not in data.columns:
        data["rolling_mean_7d"] = grouped.transform(lambda s: s.shift(1).rolling(7, min_periods=1).mean())
    if "rolling_mean_30d" not in data.columns:
        data["rolling_mean_30d"] = grouped.transform(lambda s: s.shift(1).rolling(30, min_periods=1).mean())
    if "rolling_std_7d" not in data.columns:
        data["rolling_std_7d"] = grouped.transform(lambda s: s.shift(1).rolling(7, min_periods=2).std())
    dow = data["date"].dt.dayofweek
    month = data["date"].dt.month
    doy = data["date"].dt.dayofyear
    data["dow_sin"] = np.sin(2 * np.pi * dow / 7)
    data["dow_cos"] = np.cos(2 * np.pi * dow / 7)
    data["month_sin"] = np.sin(2 * np.pi * month / 12)
    data["month_cos"] = np.cos(2 * np.pi * month / 12)
    data["doy_sin"] = np.sin(2 * np.pi * doy / 365.25)
    data["doy_cos"] = np.cos(2 * np.pi * doy / 365.25)
    data["trend"] = (data["date"] - data["date"].min()).dt.days.astype(int)
    return data


def select_daily_features(frame):
    columns = [column for column in DAILY_BASE_FEATURES if column in frame.columns]
    model_frame = frame.dropna(subset=columns + [DAILY_TARGET]).reset_index(drop=True)
    return model_frame, columns


WEEKLY_TARGET = "demand_weekly"
WEEKLY_BASE_FEATURES = [
    "woy_sin",
    "woy_cos",
    "month_sin",
    "month_cos",
    "trend",
    "lag_1w",
    "lag_4w",
    "lag_52w",
    "rolling_mean_4w",
    "rolling_mean_12w",
    "rolling_std_4w",
]


def build_weekly_features(frame):
    data = frame.copy()
    data["date"] = pd.to_datetime(data["date"], utc=True)
    data = data.sort_values(["ba", "date"]).reset_index(drop=True)
    grouped = data.groupby("ba", sort=False)["demand_weekly"]
    for lag in (1, 4, 52):
        column = f"lag_{lag}w"
        if column not in data.columns:
            data[column] = grouped.shift(lag)
    if "rolling_mean_4w" not in data.columns:
        data["rolling_mean_4w"] = grouped.transform(lambda s: s.shift(1).rolling(4, min_periods=1).mean())
    if "rolling_mean_12w" not in data.columns:
        data["rolling_mean_12w"] = grouped.transform(lambda s: s.shift(1).rolling(12, min_periods=1).mean())
    if "rolling_std_4w" not in data.columns:
        data["rolling_std_4w"] = grouped.transform(lambda s: s.shift(1).rolling(4, min_periods=2).std())
    woy = data["date"].dt.isocalendar().week.astype(int)
    month = data["date"].dt.month
    data["woy_sin"] = np.sin(2 * np.pi * woy / 52)
    data["woy_cos"] = np.cos(2 * np.pi * woy / 52)
    data["month_sin"] = np.sin(2 * np.pi * month / 12)
    data["month_cos"] = np.cos(2 * np.pi * month / 12)
    data["trend"] = (data["date"] - data["date"].min()).dt.days.astype(int)
    return data


def select_weekly_features(frame):
    columns = [column for column in WEEKLY_BASE_FEATURES if column in frame.columns]
    model_frame = frame.dropna(subset=columns + [WEEKLY_TARGET]).reset_index(drop=True)
    return model_frame, columns
