from . import config
from sklearn.ensemble import HistGradientBoostingRegressor


def seasonal_naive_predict(frame, lag_column):
    return frame[lag_column].to_numpy(dtype=float)


def build_daily_model():
    return HistGradientBoostingRegressor(
        max_iter=config.DAILY_HISTGB_ITER,
        random_state=config.TRAIN_SEED,
    )


def build_weekly_model():
    return HistGradientBoostingRegressor(
        max_iter=config.WEEKLY_HISTGB_ITER,
        random_state=config.TRAIN_SEED,
    )


def build_hourly_model():
    return HistGradientBoostingRegressor(
        max_iter=config.HOURLY_HISTGB_ITER,
        random_state=config.TRAIN_SEED,
    )
