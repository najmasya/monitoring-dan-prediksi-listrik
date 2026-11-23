import numpy as np

from . import config
from sklearn.ensemble import RandomForestRegressor


def seasonal_naive_predict(frame, lag_column):
    return frame[lag_column].to_numpy(dtype=float)


def build_model():
    return RandomForestRegressor(
        n_estimators=config.RF_N_ESTIMATORS,
        random_state=config.TRAIN_SEED,
        n_jobs=-1,
    )
