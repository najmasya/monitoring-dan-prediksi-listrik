import numpy as np
import pandas as pd

from . import config, dataset, features, metrics, mlflow_utils, models, storage


def split_data(frame, ratios, time_column="ts_utc"):
    if time_column not in frame.columns:
        raise ValueError(f"Missing time column for split: {time_column}")
    timestamps = pd.Index(frame[time_column].drop_duplicates().sort_values())
    total = len(timestamps)
    train_end = int(total * ratios[0])
    val_end = train_end + int(total * ratios[1])
    train_times = timestamps[:train_end]
    val_times = timestamps[train_end:val_end]
    test_times = timestamps[val_end:]
    return (
        frame[frame[time_column].isin(train_times)],
        frame[frame[time_column].isin(val_times)],
        frame[frame[time_column].isin(test_times)],
    )


def train():
    return train_hourly_histgb()


def check_hourly_continuity(ordered):
    counts = ordered.groupby("ba", sort=False).size()
    incomplete = counts[counts < 2]
    if not incomplete.empty:
        raise ValueError(
            f"Need at least two hourly observations per ba: {incomplete.to_dict()}"
        )
    last_two = ordered.groupby("ba", sort=False).tail(2).copy()
    last_two["gap"] = last_two.groupby("ba", sort=False)["ts_utc"].diff()
    bad = last_two.dropna(subset=["gap"])
    bad = bad[bad["gap"].ne(pd.Timedelta(hours=1))]
    if not bad.empty:
        raise ValueError(
            "Non-contiguous hourly data at the end of the series: "
            f"{bad[['ba', 'ts_utc']].to_dict('records')}"
        )


def validate_inference_features(row, columns, time_column="ts_utc"):
    missing = row[columns].isna()
    if missing.any().any():
        bad_columns = missing.columns[missing.any()].tolist()
        bad_rows = row.loc[missing.any(axis=1), ["ba", time_column]].to_dict("records")
        raise ValueError(f"Missing inference features {bad_columns} for {bad_rows}")


def filter_inference_rows(row, columns, time_column="ts_utc"):
    missing = row[columns].isna().any(axis=1)
    skipped = (
        row.loc[missing, ["ba", time_column]]
        .drop_duplicates()
        .assign(reason="insufficient recent history for inference features")
        .to_dict("records")
    )
    return row.loc[~missing].reset_index(drop=True), skipped


def batch_inference():
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    model_frame, columns = features.select_features(prepared)
    if model_frame.empty:
        raise ValueError("No rows available for batch evaluation")
    model = mlflow_utils.load_champion(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    version = str(
        mlflow_utils.champion_version(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    )

    eval_frame = (
        model_frame.sort_values(["ba", "ts_utc"])
        .groupby("ba", sort=False)
        .tail(config.BATCH_EVAL_HOURS)
        .sort_values(["ba", "ts_utc"])
        .reset_index(drop=True)
    )
    if eval_frame.empty:
        raise ValueError("No evaluation rows available")

    delta = np.asarray(model.predict(eval_frame[columns]), dtype=float)
    prediction = delta + eval_frame["lag_1h"].to_numpy(dtype=float)
    actual = eval_frame[features.TARGET].to_numpy(dtype=float)
    abs_error = np.abs(actual - prediction)
    output = pd.DataFrame(
        {
            "ba": eval_frame["ba"].to_numpy(),
            "ts_utc": eval_frame["ts_utc"].to_numpy(),
            "input_record_id": [
                f"demand:{ba}:{ts.isoformat()}"
                for ba, ts in zip(eval_frame["ba"], eval_frame["ts_utc"])
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "model_version": version,
            "actual": actual,
            "predicted": prediction,
            "abs_error": abs_error,
        }
    )
    storage.write_parquet(output, config.FORECAST_KEY)
    result = metrics.compute_metrics(actual, prediction)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "evaluation_hours": config.BATCH_EVAL_HOURS,
        "evaluation_end": eval_frame["ts_utc"].max().isoformat(),
        "metrics": result,
        "predictions": output.to_dict("records"),
    }


def hourly_forecast():
    raw = dataset.load_dataset()
    _, columns = features.select_features(features.build_features(raw))
    model = mlflow_utils.load_champion(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    version = str(
        mlflow_utils.champion_version(config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS)
    )

    ordered = raw.sort_values(["ba", "ts_utc"]).reset_index(drop=True)
    check_hourly_continuity(ordered)
    latest = ordered.groupby("ba", sort=False).tail(1)[["ba", "ts_utc"]].copy()
    target = latest.assign(ts_utc=latest["ts_utc"] + pd.Timedelta(hours=1))
    future = target.assign(demand_mwh=np.nan)
    extended = pd.concat(
        [ordered[["ba", "ts_utc", "demand_mwh"]], future], ignore_index=True
    )
    prepared = features.build_features(extended)
    row = prepared.merge(target, on=["ba", "ts_utc"], how="inner")
    if row.empty:
        raise ValueError("No inference rows matched the target timestamps")
    row, skipped = filter_inference_rows(row, columns)
    if row.empty:
        return {
            "status": "skipped",
            "model_version": version,
            "count": 0,
            "skipped": skipped,
            "reason": "Insufficient recent history for hourly inference features",
        }
    validate_inference_features(row, columns)

    delta = np.asarray(model.predict(row[columns]), dtype=float)
    prediction = delta + row["lag_1h"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": row["ba"].to_numpy(),
            "ts_utc": row["ts_utc"].to_numpy(),
            "input_record_id": [
                f"demand:{ba}:{ts.isoformat()}"
                for ba, ts in zip(row["ba"], row["ts_utc"])
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "model_version": version,
            "actual": None,
            "predicted": prediction,
            "abs_error": None,
        }
    )
    storage.write_parquet(output, config.HOURLY_FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_timestamp": row["ts_utc"].max().isoformat(),
        "skipped": skipped,
        "predictions": output.to_dict("records"),
    }


def daily_delta(frame):
    return frame[features.DAILY_TARGET].to_numpy(dtype=float) - frame["lag_1d"].to_numpy(dtype=float)


def train_daily():
    raw = dataset.load_daily_dataset()
    prepared = features.build_daily_features(raw)
    model_frame, columns = features.select_daily_features(prepared)
    train_frame, val_frame, test_frame = split_data(
        model_frame, config.TRAIN_SPLIT, time_column="date"
    )
    if len(train_frame) == 0 or len(val_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/val/test split")

    model = models.build_daily_model()
    model.fit(train_frame[columns], daily_delta(train_frame))

    val_actual = val_frame[features.DAILY_TARGET]
    val_prediction = np.asarray(model.predict(val_frame[columns]), dtype=float) + val_frame[
        "lag_1d"
    ].to_numpy(dtype=float)
    val_metrics = metrics.compute_metrics(val_actual, val_prediction)
    val_baseline_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_7d")
    )
    val_persistence_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_1d")
    )

    actual = test_frame[features.DAILY_TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_7d")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1d")
    )
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1d"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
        "n_train": len(train_frame),
        "n_val": val_metrics["n"],
        "n_test": model_metrics["n"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("daily", model_metrics),
        ("val_baseline", val_baseline_metrics),
        ("val_persistence", val_persistence_metrics),
        ("val", val_metrics),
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
            "baseline_lag": "lag_1d",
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
            "val_start": val_frame["date"].min().isoformat(),
            "val_end": val_frame["date"].max().isoformat(),
            "test_start": test_frame["date"].min().isoformat(),
            "test_end": test_frame["date"].max().isoformat(),
            "train_rows": str(len(train_frame)),
            "val_rows": str(len(val_frame)),
            "test_rows": str(len(test_frame)),
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.DAILY_MODEL_NAME,
        experiment=config.DAILY_EXPERIMENT,
        metric_key="val_mae",
        alias=config.DAILY_MODEL_ALIAS,
        baseline_mae=val_persistence_metrics["mae"],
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

    latest = (
        raw.dropna(subset=[features.DAILY_TARGET])
        .sort_values(["ba", "date"])
        .groupby("ba", sort=False)
        .tail(1)[["ba", "date"]]
        .copy()
    )
    if latest.empty:
        raise ValueError("No valid daily demand observations available")
    target = latest.assign(date=latest["date"] + pd.Timedelta(days=1))
    future = target.assign(**{features.DAILY_TARGET: np.nan})
    extended = pd.concat(
        [raw[["ba", "date", features.DAILY_TARGET]], future], ignore_index=True
    ).drop_duplicates(["ba", "date"], keep="last")
    enriched = features.build_daily_features(extended)
    row = enriched.merge(target, on=["ba", "date"], how="inner")
    if row.empty:
        raise ValueError("No daily forecast rows matched the target dates")
    row, skipped = filter_inference_rows(row, columns, time_column="date")
    if row.empty:
        return {
            "status": "skipped",
            "model_version": version,
            "count": 0,
            "skipped": skipped,
            "reason": "Insufficient recent history for daily inference features",
        }
    validate_inference_features(row, columns, time_column="date")

    delta = model.predict(row[columns])
    prediction = np.asarray(delta, dtype=float) + row["lag_1d"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": row["ba"].to_numpy(),
            "date": row["date"].to_numpy(),
            "input_record_id": [
                f"demand_daily:{ba}:{date.date().isoformat()}"
                for ba, date in zip(row["ba"], row["date"])
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "predicted": prediction,
            "model_version": version,
            "actual": None,
            "abs_error": None,
        }
    )
    storage.write_parquet(output, config.DAILY_FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_date": row["date"].max().isoformat(),
        "skipped": skipped,
        "predictions": output.to_dict("records"),
    }


def weekly_delta(frame):
    return frame[features.WEEKLY_TARGET].to_numpy(dtype=float) - frame["lag_1w"].to_numpy(dtype=float)


def train_weekly():
    raw = dataset.load_weekly_dataset()
    prepared = features.build_weekly_features(raw)
    model_frame, columns = features.select_weekly_features(prepared)
    train_frame, val_frame, test_frame = split_data(
        model_frame, config.TRAIN_SPLIT, time_column="date"
    )
    if len(train_frame) == 0 or len(val_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/val/test split")

    model = models.build_weekly_model()
    model.fit(train_frame[columns], weekly_delta(train_frame))

    val_actual = val_frame[features.WEEKLY_TARGET]
    val_prediction = np.asarray(model.predict(val_frame[columns]), dtype=float) + val_frame[
        "lag_1w"
    ].to_numpy(dtype=float)
    val_metrics = metrics.compute_metrics(val_actual, val_prediction)
    val_baseline_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_52w")
    )
    val_persistence_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_1w")
    )

    actual = test_frame[features.WEEKLY_TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_52w")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1w")
    )
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1w"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
        "n_train": len(train_frame),
        "n_val": val_metrics["n"],
        "n_test": model_metrics["n"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("weekly", model_metrics),
        ("val_baseline", val_baseline_metrics),
        ("val_persistence", val_persistence_metrics),
        ("val", val_metrics),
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
            "baseline_lag": "lag_1w",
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
            "val_start": val_frame["date"].min().isoformat(),
            "val_end": val_frame["date"].max().isoformat(),
            "test_start": test_frame["date"].min().isoformat(),
            "test_end": test_frame["date"].max().isoformat(),
            "train_rows": str(len(train_frame)),
            "val_rows": str(len(val_frame)),
            "test_rows": str(len(test_frame)),
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.WEEKLY_MODEL_NAME,
        experiment=config.WEEKLY_EXPERIMENT,
        metric_key="val_mae",
        alias=config.WEEKLY_MODEL_ALIAS,
        baseline_mae=val_persistence_metrics["mae"],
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

    latest = (
        raw.dropna(subset=[features.WEEKLY_TARGET])
        .sort_values(["ba", "date"])
        .groupby("ba", sort=False)
        .tail(1)[["ba", "date"]]
        .copy()
    )
    if latest.empty:
        raise ValueError("No valid weekly demand observations available")
    target = latest.assign(date=latest["date"] + pd.Timedelta(days=7))
    future = target.assign(**{features.WEEKLY_TARGET: np.nan})
    extended = pd.concat(
        [raw[["ba", "date", features.WEEKLY_TARGET]], future], ignore_index=True
    ).drop_duplicates(["ba", "date"], keep="last")
    enriched = features.build_weekly_features(extended)
    row = enriched.merge(target, on=["ba", "date"], how="inner")
    if row.empty:
        raise ValueError("No weekly forecast rows matched the target dates")
    row, skipped = filter_inference_rows(row, columns, time_column="date")
    if row.empty:
        return {
            "status": "skipped",
            "model_version": version,
            "count": 0,
            "skipped": skipped,
            "reason": "Insufficient recent history for weekly inference features",
        }
    validate_inference_features(row, columns, time_column="date")

    delta = model.predict(row[columns])
    mean_prediction = np.asarray(delta, dtype=float) + row["lag_1w"].to_numpy(dtype=float)
    output = pd.DataFrame(
        {
            "ba": row["ba"].to_numpy(),
            "date": row["date"].to_numpy(),
            "input_record_id": [
                f"demand_weekly:{ba}:{date.date().isoformat()}"
                for ba, date in zip(row["ba"], row["date"])
            ],
            "predicted_at": pd.Timestamp.now(tz="UTC"),
            "status": "success",
            "predicted": mean_prediction,
            "predicted_mean_mw": mean_prediction,
            "predicted_total_mwh": mean_prediction * 168.0,
            "model_version": version,
            "actual": None,
            "abs_error": None,
        }
    )
    storage.write_parquet(output, config.WEEKLY_FORECAST_KEY)
    return {
        "status": "success",
        "model_version": version,
        "count": len(output),
        "target_date": row["date"].max().isoformat(),
        "skipped": skipped,
        "predictions": output.to_dict("records"),
    }


def forecast_all():
    return {
        "status": "success",
        "hourly": hourly_forecast(),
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
    if len(train_frame) == 0 or len(val_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/val/test split")

    model = models.build_hourly_model()
    model.fit(train_frame[columns], hourly_delta(train_frame))

    val_actual = val_frame[features.TARGET]
    val_prediction = np.asarray(model.predict(val_frame[columns]), dtype=float) + val_frame[
        "lag_1h"
    ].to_numpy(dtype=float)
    val_metrics = metrics.compute_metrics(val_actual, val_prediction)
    val_baseline_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_24h")
    )
    val_persistence_metrics = metrics.compute_metrics(
        val_actual, models.seasonal_naive_predict(val_frame, "lag_1h")
    )

    actual = test_frame[features.TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, "lag_24h")
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)
    persistence_metrics = metrics.compute_metrics(
        actual, models.seasonal_naive_predict(test_frame, "lag_1h")
    )
    model_prediction = np.asarray(model.predict(test_frame[columns]), dtype=float) + test_frame[
        "lag_1h"
    ].to_numpy(dtype=float)
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    combined = {
        "mae": model_metrics["mae"],
        "rmse": model_metrics["rmse"],
        "mape": model_metrics["mape"],
        "smape": model_metrics["smape"],
        "n_train": len(train_frame),
        "n_val": val_metrics["n"],
        "n_test": model_metrics["n"],
    }
    for prefix, values in (
        ("baseline", baseline_metrics),
        ("persistence", persistence_metrics),
        ("hourly", model_metrics),
        ("val_baseline", val_baseline_metrics),
        ("val_persistence", val_persistence_metrics),
        ("val", val_metrics),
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
            "baseline_lag": "lag_1h",
            "n_features": len(columns),
            "min_improvement": config.HOURLY_MIN_IMPROVEMENT,
        },
        "metrics": combined,
        "tags": {
            "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
            "row_count": str(len(model_frame)),
            "feature_list": ",".join(columns),
            "seed": str(config.TRAIN_SEED),
            "git_commit": config.GIT_COMMIT,
            "freq": "hourly",
            "val_start": val_frame["ts_utc"].min().isoformat(),
            "val_end": val_frame["ts_utc"].max().isoformat(),
            "test_start": test_frame["ts_utc"].min().isoformat(),
            "test_end": test_frame["ts_utc"].max().isoformat(),
            "train_rows": str(len(train_frame)),
            "val_rows": str(len(val_frame)),
            "test_rows": str(len(test_frame)),
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        },
        "model": model,
        "feature_importance": None,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(
        result,
        model_name=config.HOURLY_MODEL_NAME,
        experiment=config.HOURLY_EXPERIMENT,
        metric_key="val_mae",
        alias=config.HOURLY_MODEL_ALIAS,
        baseline_mae=val_persistence_metrics["mae"],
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
