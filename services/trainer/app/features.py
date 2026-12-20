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
WEATHER_FEATURES = [
    "temperature_2m_lag_24h",
    "relative_humidity_2m_lag_24h",
    "precipitation_lag_24h",
]
DAILY_WEATHER_FEATURES = [
    "temperature_2m_lag_1d",
    "relative_humidity_2m_lag_1d",
    "precipitation_lag_1d",
]
WEEKLY_WEATHER_FEATURES = [
    "temperature_2m_lag_1w",
    "relative_humidity_2m_lag_1w",
    "precipitation_lag_1w",
]


def _complete_hourly_grid(frame):
    data = frame.reset_index(drop=True).copy()
    data["ts_utc"] = pd.to_datetime(data["ts_utc"], utc=True)
    data = data.drop_duplicates(["ba", "ts_utc"]).sort_values(["ba", "ts_utc"])
    if data.empty:
        return data.reset_index(drop=True)
    pieces = []
    for ba, group in data.groupby("ba", sort=False):
        group = group.set_index("ts_utc")
        full_index = pd.date_range(
            group.index.min(), group.index.max(), freq="1h", tz="UTC"
        )
        group = group.reindex(full_index)
        group["ba"] = ba
        group.index.name = "ts_utc"
        pieces.append(group.reset_index())
    return pd.concat(pieces, ignore_index=True)


def build_features(frame):
    data = _complete_hourly_grid(frame)
    grouped = data.groupby("ba", sort=False)["demand_mwh"]

    data["hour_of_day"] = data["ts_utc"].dt.hour
    data["day_of_week"] = data["ts_utc"].dt.dayofweek
    data["is_weekend"] = data["ts_utc"].dt.dayofweek.isin([5, 6]).astype(int)
    data["month"] = data["ts_utc"].dt.month
    data["lag_1h"] = grouped.shift(1)
    data["lag_2h"] = grouped.shift(2)
    data["lag_24h"] = grouped.shift(24)
    data["lag_168h"] = grouped.shift(168)
    data["rolling_mean_24h"] = grouped.transform(
        lambda s: s.shift(1).rolling(24, min_periods=1).mean()
    )
    data["rolling_std_24h"] = grouped.transform(
        lambda s: s.shift(1).rolling(24, min_periods=2).std()
    )
    return data


def select_features(frame, min_non_null=10):
    columns = [column for column in BASE_FEATURES if column in frame.columns]
    for column in OPTIONAL_FEATURES:
        if column in frame.columns and frame[column].notna().sum() >= min_non_null:
            columns.append(column)
    columns.extend(c for c in WEATHER_FEATURES if c in frame.columns)
    model_frame = frame.dropna(subset=columns + [TARGET]).reset_index(drop=True)
    return model_frame, columns


AVG_TARGET = "avg_demand_mw"
PEAK_TARGET = "peak_demand_mw"
DAILY_TARGET = AVG_TARGET
WIB = "Asia/Jakarta"
DAILY_BASE_FEATURES = [
    "dow_sin",
    "dow_cos",
    "month_sin",
    "month_cos",
    "doy_sin",
    "doy_cos",
    "lag_1d",
    "lag_7d",
    "lag_14d",
    "lag_30d",
    "rolling_mean_7d",
    "rolling_mean_30d",
    "rolling_std_7d",
]


def _target_prefix(target):
    if target == AVG_TARGET:
        return "avg"
    if target == PEAK_TARGET:
        return "peak"
    raise ValueError(f"Unknown period target: {target}")


def _wib_dates(values):
    dates = pd.to_datetime(values)
    if dates.dt.tz is None:
        return dates.dt.tz_localize(WIB)
    return dates.dt.tz_convert(WIB)


def build_daily_features(frame, target=DAILY_TARGET):
    data = frame.copy()
    data["date"] = _wib_dates(data["date"])
    data = data.sort_values(["ba", "date"]).reset_index(drop=True)
    prefix = _target_prefix(target)
    grouped = data.groupby("ba", sort=False)[target]
    for lag in (1, 7, 14, 30):
        data[f"{prefix}_lag_{lag}d"] = grouped.shift(lag)
    data[f"{prefix}_rolling_mean_7d"] = grouped.transform(
        lambda s: s.shift(1).rolling(7, min_periods=1).mean()
    )
    data[f"{prefix}_rolling_mean_30d"] = grouped.transform(
        lambda s: s.shift(1).rolling(30, min_periods=1).mean()
    )
    data[f"{prefix}_rolling_std_7d"] = grouped.transform(
        lambda s: s.shift(1).rolling(7, min_periods=2).std()
    )
    dow = data["date"].dt.dayofweek
    month = data["date"].dt.month
    doy = data["date"].dt.dayofyear
    data["dow_sin"] = np.sin(2 * np.pi * dow / 7)
    data["dow_cos"] = np.cos(2 * np.pi * dow / 7)
    data["month_sin"] = np.sin(2 * np.pi * month / 12)
    data["month_cos"] = np.cos(2 * np.pi * month / 12)
    data["doy_sin"] = np.sin(2 * np.pi * doy / 365.25)
    data["doy_cos"] = np.cos(2 * np.pi * doy / 365.25)
    return data


def select_daily_features(frame, target=DAILY_TARGET):
    prefix = _target_prefix(target)
    columns = [
        column if not column.startswith(("lag_", "rolling_")) else f"{prefix}_{column}"
        for column in DAILY_BASE_FEATURES
    ]
    columns = [column for column in columns if column in frame.columns] + [
        c for c in DAILY_WEATHER_FEATURES if c in frame.columns
    ]
    model_frame = frame.dropna(subset=columns + [target]).reset_index(drop=True)
    return model_frame, columns


WEEKLY_TARGET = AVG_TARGET
WEEKLY_BASE_FEATURES = [
    "woy_sin",
    "woy_cos",
    "month_sin",
    "month_cos",
    "lag_1w",
    "lag_4w",
    "lag_52w",
    "rolling_mean_4w",
    "rolling_mean_12w",
    "rolling_std_4w",
]


def build_weekly_features(frame, target=WEEKLY_TARGET):
    data = frame.copy()
    data["date"] = _wib_dates(data["date"])
    data = data.sort_values(["ba", "date"]).reset_index(drop=True)
    prefix = _target_prefix(target)
    grouped = data.groupby("ba", sort=False)[target]
    for lag in (1, 4, 52):
        data[f"{prefix}_lag_{lag}w"] = grouped.shift(lag)
    data[f"{prefix}_rolling_mean_4w"] = grouped.transform(
        lambda s: s.shift(1).rolling(4, min_periods=1).mean()
    )
    data[f"{prefix}_rolling_mean_12w"] = grouped.transform(
        lambda s: s.shift(1).rolling(12, min_periods=1).mean()
    )
    data[f"{prefix}_rolling_std_4w"] = grouped.transform(
        lambda s: s.shift(1).rolling(4, min_periods=2).std()
    )
    woy = data["date"].dt.isocalendar().week.astype(int)
    month = data["date"].dt.month
    data["woy_sin"] = np.sin(2 * np.pi * woy / 52)
    data["woy_cos"] = np.cos(2 * np.pi * woy / 52)
    data["month_sin"] = np.sin(2 * np.pi * month / 12)
    data["month_cos"] = np.cos(2 * np.pi * month / 12)
    return data


def select_weekly_features(frame, target=WEEKLY_TARGET):
    prefix = _target_prefix(target)
    columns = [
        column if not column.startswith(("lag_", "rolling_")) else f"{prefix}_{column}"
        for column in WEEKLY_BASE_FEATURES
    ]
    columns = [column for column in columns if column in frame.columns] + [
        c for c in WEEKLY_WEATHER_FEATURES if c in frame.columns
    ]
    model_frame = frame.dropna(subset=columns + [target]).reset_index(drop=True)
    return model_frame, columns
