from . import config
from sklearn.ensemble import (
    GradientBoostingRegressor,
    HistGradientBoostingRegressor,
    RandomForestRegressor,
)


def seasonal_naive_predict(frame, lag_column):
    return frame[lag_column].to_numpy(dtype=float)


def build_random_forest():
    return RandomForestRegressor(
        n_estimators=config.TREE_ESTIMATORS,
        max_depth=config.RF_MAX_DEPTH,
        min_samples_leaf=config.RF_MIN_SAMPLES_LEAF,
        random_state=config.TRAIN_SEED,
        n_jobs=-1,
    )


def build_gradient_boosting(max_depth=None):
    return GradientBoostingRegressor(
        n_estimators=config.GB_N_ESTIMATORS,
        learning_rate=config.GB_LEARNING_RATE,
        max_depth=config.GB_MAX_DEPTH if max_depth is None else max_depth,
        random_state=config.TRAIN_SEED,
    )


def build_weekly_gradient_boosting():
    return build_gradient_boosting(max_depth=config.GB_WEEKLY_MAX_DEPTH)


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
