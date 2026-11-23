import numpy as np


def compute_metrics(y_true, y_pred):
    actual = np.asarray(y_true, dtype=float)
    predicted = np.asarray(y_pred, dtype=float)
    valid = np.isfinite(actual) & np.isfinite(predicted)
    actual = actual[valid]
    predicted = predicted[valid]
    if len(actual) == 0:
        return {"mae": None, "rmse": None, "mape": None, "smape": None, "n": 0}

    error = np.abs(actual - predicted)
    nonzero = actual != 0
    mape = None
    if nonzero.any():
        mape = float(np.mean(error[nonzero] / np.abs(actual[nonzero])) * 100)

    denominator = np.abs(actual) + np.abs(predicted)
    usable = denominator != 0
    smape = None
    if usable.any():
        smape = float(np.mean(2 * error[usable] / denominator[usable]) * 100)

    return {
        "mae": float(np.mean(error)),
        "rmse": float(np.sqrt(np.mean((actual - predicted) ** 2))),
        "mape": mape,
        "smape": smape,
        "n": int(len(actual)),
    }
