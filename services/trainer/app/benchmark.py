import os
import pickle
import time

import mlflow
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

from . import config, dataset, features, metrics, storage

EXPERIMENT = os.getenv("BENCHMARK_EXPERIMENT", "model_benchmark")
FREQ = os.getenv("BENCHMARK_FREQ", "hourly")
FOLDS = int(os.getenv("BENCHMARK_FOLDS", "4"))
VALIDATION_HOURS = int(os.getenv("BENCHMARK_VALIDATION_HOURS", str(24 * 183)))
VALIDATION_DAYS = int(os.getenv("BENCHMARK_VALIDATION_DAYS", "90"))
VALIDATION_WEEKS = int(os.getenv("BENCHMARK_VALIDATION_WEEKS", "13"))
HISTGB_ITER = int(os.getenv("BENCHMARK_HISTGB_ITER", "200"))

CYCLIC = ["hour_sin", "hour_cos", "dow_sin", "dow_cos", "trend"]
LEVEL_FEATURES = CYCLIC + ["lag_1h", "lag_24h"]
DIFF_FEATURES = CYCLIC + ["lag_1h"]
DAILY_CYCLIC = ["dow_sin", "dow_cos", "month_sin", "month_cos", "doy_sin", "doy_cos", "trend"]
DAILY_LEVEL_FEATURES = DAILY_CYCLIC + ["lag_1d", "lag_7d"]
DAILY_DIFF_FEATURES = DAILY_CYCLIC + ["lag_1d", "lag_7d"]
WEEKLY_CYCLIC = ["woy_sin", "woy_cos", "month_sin", "month_cos", "trend"]
WEEKLY_LEVEL_FEATURES = WEEKLY_CYCLIC + ["lag_1w", "lag_4w"]
WEEKLY_DIFF_FEATURES = WEEKLY_CYCLIC + ["lag_1w", "lag_4w"]
LAG_COLUMNS = ["lag_1h", "lag_2h", "lag_24h", "lag_168h", "rolling_mean_24h", "rolling_std_24h"]
METRIC_KEYS = ["mae", "rmse", "mape", "smape"]


def is_daily():
    return FREQ == "daily"


def is_weekly():
    return FREQ == "weekly"


def target_column():
    if is_weekly():
        return features.WEEKLY_TARGET
    if is_daily():
        return features.DAILY_TARGET
    return features.TARGET


def lag_column():
    if is_weekly():
        return "lag_1w"
    if is_daily():
        return "lag_1d"
    return "lag_1h"


def time_column():
    return "ts_utc" if not (is_daily() or is_weekly()) else "date"


def validation_length():
    if is_weekly():
        return VALIDATION_WEEKS
    if is_daily():
        return VALIDATION_DAYS
    return VALIDATION_HOURS


def mask_gaps(frame):
    data = frame.copy()
    gap = data.groupby("ba")["ts_utc"].diff()
    invalid = gap.notna() & gap.ne(pd.Timedelta(hours=1))
    columns = [column for column in LAG_COLUMNS if column in data.columns]
    data.loc[invalid, columns] = np.nan
    return data


def augment(frame):
    data = frame.copy()
    origin = data["ts_utc"].min()
    hour = data["ts_utc"].dt.hour
    dow = data["ts_utc"].dt.dayofweek
    data["hour_sin"] = np.sin(2 * np.pi * hour / 24)
    data["hour_cos"] = np.cos(2 * np.pi * hour / 24)
    data["dow_sin"] = np.sin(2 * np.pi * dow / 7)
    data["dow_cos"] = np.cos(2 * np.pi * dow / 7)
    data["trend"] = (data["ts_utc"] - origin).dt.total_seconds() / 86400
    return data


def load_frame():
    if is_weekly():
        raw = dataset.load_weekly_dataset()
        prepared = features.build_weekly_features(raw)
        return features.select_weekly_features(prepared)
    if is_daily():
        raw = dataset.load_daily_dataset()
        prepared = features.build_daily_features(raw)
        return features.select_daily_features(prepared)
    raw = dataset.load_dataset()
    prepared = mask_gaps(features.build_features(raw))
    frame, columns = features.select_features(prepared)
    return augment(frame), columns


def target(frame, mode):
    values = frame[target_column()].to_numpy(dtype=float)
    if mode == "diff":
        return values - frame[lag_column()].to_numpy(dtype=float)
    return values


def inverse(frame, prediction, mode):
    if mode == "diff":
        return np.asarray(prediction, dtype=float) + frame[lag_column()].to_numpy(dtype=float)
    return np.asarray(prediction, dtype=float)


def make_folds(frame):
    stamps = pd.Index(frame[time_column()].drop_duplicates().sort_values())
    length = validation_length()
    folds = []
    for number in range(1, FOLDS + 1):
        end = len(stamps) - (FOLDS - number) * length
        start = end - length
        if start <= 0:
            continue
        start_ts, end_ts = stamps[start], stamps[end - 1]
        train = frame[frame[time_column()].lt(start_ts)]
        valid = frame[frame[time_column()].ge(start_ts) & frame[time_column()].le(end_ts)]
        if len(train) and len(valid):
            folds.append((number, train, valid))
    return folds


def naive(fn):
    def predict(train, valid):
        started = time.monotonic()
        prediction = np.asarray(fn(train, valid), dtype=float)
        return prediction, 0, time.monotonic() - started
    return predict


def sklearn_predictor(factory, columns, mode):
    def predict(train, valid):
        started = time.monotonic()
        model = factory()
        model.fit(train[columns], target(train, mode))
        prediction = inverse(valid, model.predict(valid[columns]), mode)
        return prediction, len(pickle.dumps(model)), time.monotonic() - started
    return predict


def drift_predictor(per_period):
    def fn(train, valid):
        delta = train[target_column()] - train[lag_column()]
        if per_period:
            column = time_column()
            if is_weekly():
                train_key, valid_key = train[column].dt.month, valid[column].dt.month
            elif is_daily():
                train_key, valid_key = train[column].dt.dayofweek, valid[column].dt.dayofweek
            else:
                train_key, valid_key = train[column].dt.hour, valid[column].dt.hour
            by_key = delta.groupby(train_key).mean()
            drift = valid_key.map(by_key).fillna(delta.mean())
        else:
            drift = pd.Series(delta.mean(), index=valid.index)
        return valid[lag_column()].to_numpy(dtype=float) + drift.to_numpy(dtype=float)
    return fn


def sarimax_predictor(train, valid):
    from statsmodels.tsa.statespace.sarimax import SARIMAX
    started = time.monotonic()
    series = train[target_column()].to_numpy(dtype=float)
    actual = valid[target_column()].to_numpy(dtype=float)
    if is_weekly():
        seasonal_order = (1, 0, 1, 52)
    elif is_daily():
        seasonal_order = (1, 0, 1, 7)
    else:
        seasonal_order = (0, 0, 0, 0)
    result = SARIMAX(
        series,
        order=(1, 1, 1),
        seasonal_order=seasonal_order,
        enforce_stationarity=False,
        enforce_invertibility=False,
    ).fit(disp=False)
    extended = result.append(actual, refit=False)
    start = len(series)
    prediction = np.asarray(
        extended.predict(start=start, end=start + len(actual) - 1, dynamic=False),
        dtype=float,
    )
    limit = float(np.nanmax(series)) * 10
    if not np.isfinite(prediction).all() or np.nanmax(np.abs(prediction)) > limit:
        raise ValueError("unstable sarimax prediction")
    return prediction, len(pickle.dumps(result.params)), time.monotonic() - started


def candidates(production_columns):
    if is_weekly():
        diff = WEEKLY_DIFF_FEATURES
        seasonal_column = "lag_52w"
    elif is_daily():
        diff = DAILY_DIFF_FEATURES
        seasonal_column = "lag_7d"
    else:
        diff = DIFF_FEATURES
        seasonal_column = "lag_24h"
    return [
        ("seasonal_naive", naive(lambda tr, va: va[seasonal_column].to_numpy(dtype=float))),
        ("persistence_drift", naive(drift_predictor(True))),
        (
            "histgb_diff",
            sklearn_predictor(
                lambda: HistGradientBoostingRegressor(
                    max_iter=HISTGB_ITER, random_state=config.TRAIN_SEED
                ),
                diff,
                "diff",
            ),
        ),
    ]


def evaluate(predictor, folds):
    rows = []
    for number, train, valid in folds:
        try:
            prediction, size, seconds = predictor(train, valid)
            result = metrics.compute_metrics(valid[target_column()], prediction)
            result.update(
                {
                    "fold": number,
                    "model_bytes": int(size),
                    "fit_seconds": round(float(seconds), 3),
                    "status": "ok",
                }
            )
        except Exception as exc:
            result = {"fold": number, "status": f"error: {type(exc).__name__}"}
            for key in METRIC_KEYS + ["model_bytes", "fit_seconds"]:
                result[key] = None
        rows.append(result)
    return rows


def summarize(rows):
    summary = {}
    for key in METRIC_KEYS + ["model_bytes", "fit_seconds"]:
        values = [
            row[key]
            for row in rows
            if row.get(key) is not None and np.isfinite(row[key])
        ]
        summary[f"mean_{key}"] = float(np.mean(values)) if values else None
        summary[f"worst_{key}"] = float(np.max(values)) if values else None
    summary["folds_ok"] = int(sum(row.get("status") == "ok" for row in rows))
    summary["eligible"] = int(summary["folds_ok"] == FOLDS)
    return summary


def setup():
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT)


def run_tags(frame):
    return {
        "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
        "row_count": str(len(frame)),
        "git_commit": config.GIT_COMMIT,
        "freq": FREQ,
        "horizon": "one_step",
        "folds": str(FOLDS),
        "validation": str(validation_length()),
    }


def log_candidate(name, rows, summary, tags):
    with mlflow.start_run(run_name=name):
        mlflow.set_tags({**tags, "benchmark": "true", "model": name})
        mlflow.log_param("candidate", name)
        mlflow.log_metrics({key: value for key, value in summary.items() if value is not None})
        for row in rows:
            values = {key: row[key] for key in METRIC_KEYS if row.get(key) is not None}
            if values:
                mlflow.log_metrics(values, step=int(row["fold"]))
        mlflow.log_text(pd.DataFrame(rows).to_csv(index=False), "fold_metrics.csv")


def log_summary(all_rows, leaderboard, tags):
    with mlflow.start_run(run_name="benchmark_summary"):
        mlflow.set_tags({**tags, "benchmark": "true", "summary": "true"})
        mlflow.log_dict(
            {"candidates": leaderboard, "folds": all_rows},
            "benchmark_summary.json",
        )
        mlflow.log_text(pd.DataFrame(all_rows).to_csv(index=False), "benchmark_results.csv")
        mlflow.log_text(pd.DataFrame(leaderboard).to_csv(index=False), "benchmark_leaderboard.csv")


def main():
    frame, production_columns = load_frame()
    folds = make_folds(frame)
    if not folds:
        raise ValueError("Not enough data for walk-forward folds")
    setup()
    tags = run_tags(frame)
    all_rows = []
    leaderboard = []
    for name, predictor in candidates(production_columns):
        rows = evaluate(predictor, folds)
        summary = summarize(rows)
        log_candidate(name, rows, summary, tags)
        for row in rows:
            all_rows.append({"candidate": name, **row})
        leaderboard.append({"candidate": name, **summary})
        print(f"{name}: mean_mae={summary['mean_mae']} folds_ok={summary['folds_ok']}")
    log_summary(all_rows, leaderboard, tags)
    table = pd.DataFrame(leaderboard).sort_values(
        ["eligible", "mean_mae"], ascending=[False, True]
    )
    columns = [
        "candidate",
        "mean_mae",
        "mean_mape",
        "worst_mae",
        "mean_model_bytes",
        "folds_ok",
        "eligible",
    ]
    print(table[columns].to_string(index=False))
    return table


if __name__ == "__main__":
    main()
