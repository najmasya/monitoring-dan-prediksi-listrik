import numpy as np
import pandas as pd

from . import config, dataset, features, metrics, mlflow_utils, models, storage


def split_data(frame, ratios):
    total = len(frame)
    train_end = int(total * ratios[0])
    val_end = train_end + int(total * ratios[1])
    return frame.iloc[:train_end], frame.iloc[train_end:val_end], frame.iloc[val_end:]


def train():
    return train_hourly_histgb()


def batch_inference():
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    _, columns = features.select_features(prepared)
    model = mlflow_utils.load_champion(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    version = str(
        mlflow_utils.champion_version(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    )

    latest = prepared.sort_values(["ba", "ts_utc"]).groupby("ba", sort=False).tail(1).copy()
    target = latest["ts_utc"] + pd.Timedelta(hours=1)
    latest["hour_of_day"] = target.dt.hour.astype(int)
    latest["day_of_week"] = target.dt.dayofweek.astype(int)
    latest["is_weekend"] = target.dt.dayofweek.isin([5, 6]).astype(int)
    latest["month"] = target.dt.month.astype(int)

    delta = np.asarray(model.predict(latest[columns].fillna(0)), dtype=float)
    prediction = delta + latest["lag_1h"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": latest["ba"].to_numpy(),
            "ts_utc": target.to_numpy(),
            "input_record_id": [
                f"demand:{ba}:{ts.isoformat()}" for ba, ts in zip(latest["ba"], target)
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "model_version": version,
            "actual": None,
            "predicted": prediction,
            "abs_error": None,
        }
    )
    storage.write_parquet(output, config.FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_timestamp": target.max().isoformat(),
        "predictions": output.to_dict("records"),
    }


def daily_delta(frame):
    return frame[features.DAILY_TARGET].to_numpy(dtype=float) - frame["lag_1d"].to_numpy(dtype=float)


def train_daily():
    raw = dataset.load_daily_dataset()
    prepared = features.build_daily_features(raw)
    model_frame, columns = features.select_daily_features(prepared)
    train_frame, val_frame, test_frame = split_data(model_frame, config.TRAIN_SPLIT)
    if len(train_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/test split")

    actual = test_frame[features.DAILY_TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_7d")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1d")
    )

    model = models.build_daily_model()
    model.fit(train_frame[columns], daily_delta(train_frame))
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1d"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("daily", model_metrics),
    ):
        for key, value in values.items():
            if key != "n" and value is not None:
                combined[f"{prefix}_{key}"] = value

    result = {
        "run_name": "histgb_diff_daily",
        "params": {
            "model": "HistGradientBoostingRegressor",
            "max_iter": config.DAILY_HISTGB_ITER,
            "random_state": config.TRAIN_SEED,
            "target_mode": "diff",
            "baseline_lag": "lag_7d",
            "n_features": len(columns),
        },
        "metrics": combined,
        "tags": {
            "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
            "row_count": str(len(model_frame)),
            "feature_list": ",".join(columns),
            "seed": str(config.TRAIN_SEED),
            "git_commit": config.GIT_COMMIT,
            "freq": "daily",
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.DAILY_MODEL_NAME,
        experiment=config.DAILY_EXPERIMENT,
        metric_key="mae",
        alias=config.DAILY_MODEL_ALIAS,
    )
    return {
        "status": "success",
        "run_id": run_id,
        "model_version": model_version,
        "promoted_to_champion": promoted,
        "rows": {
            "raw": len(raw),
            "model": len(model_frame),
            "train": len(train_frame),
            "val": len(val_frame),
            "test": len(test_frame),
        },
        "features": columns,
        "metrics": combined,
    }


def daily_forecast():
    raw = dataset.load_daily_dataset()
    _, columns = features.select_daily_features(features.build_daily_features(raw))
    model = mlflow_utils.load_champion(config.DAILY_MODEL_NAME, config.DAILY_MODEL_ALIAS)
    version = str(
        mlflow_utils.champion_version(config.DAILY_MODEL_NAME, config.DAILY_MODEL_ALIAS)
    )

    latest = raw.sort_values(["ba", "date"]).groupby("ba", sort=False).tail(1).copy()
    target_date = latest["date"] + pd.Timedelta(days=1)
    future = pd.DataFrame(
        {
            "ba": latest["ba"].to_numpy(),
            "date": target_date.to_numpy(),
            features.DAILY_TARGET: np.nan,
        }
    )
    extended = pd.concat(
        [raw[["ba", "date", features.DAILY_TARGET]], future], ignore_index=True
    )
    enriched = features.build_daily_features(extended)
    row = enriched[enriched["date"].eq(target_date.max())].copy()
    delta = model.predict(row[columns])
    prediction = np.asarray(delta, dtype=float) + row["lag_1d"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": row["ba"].to_numpy(),
            "date": target_date.to_numpy(),
            "input_record_id": [
                f"demand_daily:{ba}:{date.date().isoformat()}"
                for ba, date in zip(row["ba"], target_date)
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "predicted": prediction,
            "model_version": version,
            "actual": None,
        }
    )
    storage.write_parquet(output, config.DAILY_FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_date": target_date.max().isoformat(),
        "predictions": output.to_dict("records"),
    }


def weekly_delta(frame):
    return frame[features.WEEKLY_TARGET].to_numpy(dtype=float) - frame["lag_1w"].to_numpy(dtype=float)


def train_weekly():
    raw = dataset.load_weekly_dataset()
    prepared = features.build_weekly_features(raw)
    model_frame, columns = features.select_weekly_features(prepared)
    train_frame, val_frame, test_frame = split_data(model_frame, config.TRAIN_SPLIT)
    if len(train_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/test split")

    actual = test_frame[features.WEEKLY_TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_52w")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1w")
    )

    model = models.build_weekly_model()
    model.fit(train_frame[columns], weekly_delta(train_frame))
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1w"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("weekly", model_metrics),
    ):
        for key, value in values.items():
            if key != "n" and value is not None:
                combined[f"{prefix}_{key}"] = value

    result = {
        "run_name": "histgb_diff_weekly",
        "params": {
            "model": "HistGradientBoostingRegressor",
            "max_iter": config.WEEKLY_HISTGB_ITER,
            "random_state": config.TRAIN_SEED,
            "target_mode": "diff",
            "baseline_lag": "lag_52w",
            "n_features": len(columns),
            "min_improvement": config.WEEKLY_MIN_IMPROVEMENT,
        },
        "metrics": combined,
        "tags": {
            "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
            "row_count": str(len(model_frame)),
            "feature_list": ",".join(columns),
            "seed": str(config.TRAIN_SEED),
            "git_commit": config.GIT_COMMIT,
            "freq": "weekly",
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.WEEKLY_MODEL_NAME,
        experiment=config.WEEKLY_EXPERIMENT,
        metric_key="mae",
        alias=config.WEEKLY_MODEL_ALIAS,
        baseline_mae=persistence_metrics["mae"],
        min_improvement=config.WEEKLY_MIN_IMPROVEMENT,
    )
    return {
        "status": "success",
        "run_id": run_id,
        "model_version": model_version,
        "promoted_to_champion": promoted,
        "rows": {
            "raw": len(raw),
            "model": len(model_frame),
            "train": len(train_frame),
            "val": len(val_frame),
            "test": len(test_frame),
        },
        "features": columns,
        "metrics": combined,
    }


def weekly_forecast():
    raw = dataset.load_weekly_dataset()
    _, columns = features.select_weekly_features(features.build_weekly_features(raw))
    model = mlflow_utils.load_champion(config.WEEKLY_MODEL_NAME, config.WEEKLY_MODEL_ALIAS)
    version = str(
        mlflow_utils.champion_version(config.WEEKLY_MODEL_NAME, config.WEEKLY_MODEL_ALIAS)
    )

    latest = raw.sort_values(["ba", "date"]).groupby("ba", sort=False).tail(1).copy()
    target_date = latest["date"] + pd.Timedelta(days=7)
    future = pd.DataFrame(
        {
            "ba": latest["ba"].to_numpy(),
            "date": target_date.to_numpy(),
            features.WEEKLY_TARGET: np.nan,
        }
    )
    extended = pd.concat(
        [raw[["ba", "date", features.WEEKLY_TARGET]], future], ignore_index=True
    )
    enriched = features.build_weekly_features(extended)
    row = enriched[enriched["date"].eq(target_date.max())].copy()
    delta = model.predict(row[columns])
    mean_prediction = np.asarray(delta, dtype=float) + row["lag_1w"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": row["ba"].to_numpy(),
            "date": target_date.to_numpy(),
            "input_record_id": [
                f"demand_weekly:{ba}:{date.date().isoformat()}"
                for ba, date in zip(row["ba"], target_date)
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "predicted_mean_mw": mean_prediction,
            "predicted_total_mwh": mean_prediction * 168.0,
            "model_version": version,
            "actual": None,
        }
    )
    storage.write_parquet(output, config.WEEKLY_FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_date": target_date.max().isoformat(),
        "predictions": output.to_dict("records"),
    }


def forecast_all():
    return {
        "status": "success",
        "hourly": batch_inference(),
        "daily": daily_forecast(),
        "weekly": weekly_forecast(),
    }


def hourly_delta(frame):
    return frame[features.TARGET].to_numpy(dtype=float) - frame["lag_1h"].to_numpy(dtype=float)


def train_hourly_histgb():
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    model_frame, columns = features.select_features(prepared)
    train_frame, val_frame, test_frame = split_data(model_frame, config.TRAIN_SPLIT)
    if len(train_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/test split")

    actual = test_frame[features.TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_24h")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1h")
    )

    model = models.build_hourly_model()
    model.fit(train_frame[columns], hourly_delta(train_frame))
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1h"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("hourly", model_metrics),
    ):
        for key, value in values.items():
            if key != "n" and value is not None:
                combined[f"{prefix}_{key}"] = value

    result = {
        "run_name": "histgb_diff_hourly",
        "params": {
            "model": "HistGradientBoostingRegressor",
            "max_iter": config.HOURLY_HISTGB_ITER,
            "random_state": config.TRAIN_SEED,
            "target_mode": "diff",
            "baseline_lag": "lag_24h",
            "n_features": len(columns),
            "min_improvement": config.HOURLY_MIN_IMPROVEMENT,
        },
        "metrics": combined,
        "tags": {
            "dataset_version": storage.object_version(config.FEATURES_KEY),
            "row_count": str(len(model_frame)),
            "feature_list": ",".join(columns),
            "seed": str(config.TRAIN_SEED),
            "git_commit": config.GIT_COMMIT,
            "freq": "hourly",
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.FEATURES_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.HOURLY_MODEL_NAME,
        experiment=config.HOURLY_EXPERIMENT,
        metric_key="mae",
        alias=config.HOURLY_MODEL_ALIAS,
        baseline_mae=persistence_metrics["mae"],
        min_improvement=config.HOURLY_MIN_IMPROVEMENT,
    )
    return {
        "status": "success",
        "run_id": run_id,
        "model_version": model_version,
        "promoted_to_champion": promoted,
        "rows": {
            "raw": len(raw),
            "model": len(model_frame),
            "train": len(train_frame),
            "val": len(val_frame),
            "test": len(test_frame),
        },
        "features": columns,
        "metrics": combined,
    }
