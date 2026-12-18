import os
import pickle
import time

import mlflow
import numpy as np
import pandas as pd
from sklearn.ensemble import ExtraTreesRegressor, RandomForestRegressor

from . import config, dataset, features, jobs, metrics, models, storage

EXPERIMENT = os.getenv("BENCHMARK_EXPERIMENT", "model_benchmark")
FREQ = os.getenv("BENCHMARK_FREQ", "hourly")
BENCHMARK_TREES = int(os.getenv("BENCHMARK_TREES", "200"))
METRIC_KEYS = ["mae", "rmse", "mape", "smape"]
TEST_METRIC_KEYS = [f"test_{key}" for key in METRIC_KEYS]
SUMMARY_KEYS = METRIC_KEYS + TEST_METRIC_KEYS + ["model_bytes", "fit_seconds", "test_n"]


def is_daily():
    return FREQ.startswith("daily")


def is_weekly():
    return FREQ.startswith("weekly")


def target_column():
    if is_weekly() or is_daily():
        return features.PEAK_TARGET if FREQ.endswith("_peak") else features.AVG_TARGET
    return features.TARGET


def lag_column():
    if is_weekly():
        return f"{features._target_prefix(target_column())}_lag_1w"
    if is_daily():
        return f"{features._target_prefix(target_column())}_lag_1d"
    return "lag_1h"


def time_column():
    return "ts_utc" if not (is_daily() or is_weekly()) else "date"


def load_frame():
    if is_weekly():
        raw = dataset.load_weekly_dataset()
        prepared = features.build_weekly_features(raw, target_column())
        return features.select_weekly_features(prepared, target_column())
    if is_daily():
        raw = dataset.load_daily_dataset()
        prepared = features.build_daily_features(raw, target_column())
        return features.select_daily_features(prepared, target_column())
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    return features.select_features(prepared)


def target(frame, mode):
    values = frame[target_column()].to_numpy(dtype=float)
    if mode == "diff":
        return values - frame[lag_column()].to_numpy(dtype=float)
    return values


def inverse(frame, prediction, mode):
    if mode == "diff":
        return np.asarray(prediction, dtype=float) + frame[lag_column()].to_numpy(dtype=float)
    return np.asarray(prediction, dtype=float)


def split_frame(frame):
    train, valid, test = jobs.split_data(frame, config.TRAIN_SPLIT, time_column())
    if len(train) == 0 or len(valid) == 0 or len(test) == 0:
        raise ValueError("Not enough rows for the configured train/val/test split")
    return [(1, train, valid, test)]


def naive(fn):
    def predict(train, valid, test):
        started = time.monotonic()
        valid_prediction = np.asarray(fn(train, valid), dtype=float)
        test_prediction = np.asarray(fn(train, test), dtype=float)
        return valid_prediction, test_prediction, 0, time.monotonic() - started

    return predict


def sklearn_predictor(factory, columns, mode):
    def predict(train, valid, test):
        started = time.monotonic()
        model = factory()
        model.fit(train[columns], target(train, mode))
        valid_prediction = inverse(valid, model.predict(valid[columns]), mode)
        test_prediction = inverse(test, model.predict(test[columns]), mode)
        return (
            valid_prediction,
            test_prediction,
            len(pickle.dumps(model)),
            time.monotonic() - started,
        )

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


def histgb_factory():
    if is_weekly():
        return models.build_weekly_model()
    if is_daily():
        return models.build_daily_model()
    return models.build_hourly_model()


def tree_factory(model_class):
    return model_class(
        n_estimators=BENCHMARK_TREES,
        random_state=config.TRAIN_SEED,
        n_jobs=-1,
    )


def candidates(production_columns):
    if is_weekly():
        seasonal_column = f"{features._target_prefix(target_column())}_lag_52w"
    elif is_daily():
        seasonal_column = f"{features._target_prefix(target_column())}_lag_7d"
    else:
        seasonal_column = "lag_24h"
    return [
        (
            "random_forest_diff",
            sklearn_predictor(
                lambda: tree_factory(RandomForestRegressor), production_columns, "diff"
            ),
        ),
        ("histgb_diff", sklearn_predictor(histgb_factory, production_columns, "diff")),
        (
            "extra_trees_diff",
            sklearn_predictor(
                lambda: tree_factory(ExtraTreesRegressor), production_columns, "diff"
            ),
        ),
        ("seasonal_naive", naive(lambda tr, va: va[seasonal_column].to_numpy(dtype=float))),
        ("persistence_drift", naive(drift_predictor(True))),
    ]


def evaluate(predictor, folds):
    rows = []
    for number, train, valid, test in folds:
        try:
            valid_prediction, test_prediction, size, seconds = predictor(train, valid, test)
            result = metrics.compute_metrics(valid[target_column()], valid_prediction)
            test_result = metrics.compute_metrics(test[target_column()], test_prediction)
            result.update(
                {
                    "fold": number,
                    "model_bytes": int(size),
                    "fit_seconds": round(float(seconds), 3),
                    "status": "ok",
                }
            )
            for key in METRIC_KEYS:
                result[f"test_{key}"] = test_result[key]
            result["test_n"] = test_result["n"]
        except Exception as exc:
            result = {"fold": number, "status": f"error: {type(exc).__name__}"}
            for key in SUMMARY_KEYS:
                result[key] = None
        rows.append(result)
    return rows


def summarize(rows):
    summary = {}
    for key in SUMMARY_KEYS:
        values = [
            row[key]
            for row in rows
            if row.get(key) is not None and np.isfinite(row[key])
        ]
        summary[f"mean_{key}"] = float(np.mean(values)) if values else None
        summary[f"worst_{key}"] = float(np.max(values)) if values else None
    summary["folds_ok"] = int(sum(row.get("status") == "ok" for row in rows))
    summary["eligible"] = int(summary["folds_ok"] == len(rows))
    return summary


def setup():
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT)


def run_tags(frame, columns, train, valid, test):
    time_key = time_column()
    return {
        "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
        "row_count": str(len(frame)),
        "feature_list": ",".join(columns),
        "git_commit": config.GIT_COMMIT,
        "freq": FREQ,
        "horizon": "one_step",
        "split": ",".join(str(value) for value in config.TRAIN_SPLIT),
        "seed": str(config.TRAIN_SEED),
        "train_rows": str(len(train)),
        "val_rows": str(len(valid)),
        "test_rows": str(len(test)),
        "val_start": valid[time_key].min().isoformat(),
        "val_end": valid[time_key].max().isoformat(),
        "test_start": test[time_key].min().isoformat(),
        "test_end": test[time_key].max().isoformat(),
    }


def log_candidate(name, rows, summary, tags, columns):
    with mlflow.start_run(run_name=name):
        mlflow.set_tags({**tags, "benchmark": "true", "model": name})
        mlflow.log_params(
            {
                "candidate": name,
                "target_mode": "diff",
                "n_features": len(columns),
                "feature_list": ",".join(columns),
            }
        )
        mlflow.log_metrics({key: value for key, value in summary.items() if value is not None})
        for row in rows:
            values = {
                key: row[key]
                for key in METRIC_KEYS + TEST_METRIC_KEYS
                if row.get(key) is not None
            }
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
    folds = split_frame(frame)
    _, train, valid, test = folds[0]
    setup()
    tags = run_tags(frame, production_columns, train, valid, test)
    all_rows = []
    leaderboard = []
    for name, predictor in candidates(production_columns):
        rows = evaluate(predictor, folds)
        summary = summarize(rows)
        log_candidate(name, rows, summary, tags, production_columns)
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
        "mean_test_mae",
        "mean_model_bytes",
        "folds_ok",
        "eligible",
    ]
    print(table[columns].to_string(index=False))
    return table


if __name__ == "__main__":
    main()
