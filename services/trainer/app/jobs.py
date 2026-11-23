import pandas as pd

from . import config, dataset, features, metrics, mlflow_utils, models, storage


def split_data(frame, ratios):
    total = len(frame)
    train_end = int(total * ratios[0])
    val_end = train_end + int(total * ratios[1])
    return frame.iloc[:train_end], frame.iloc[train_end:val_end], frame.iloc[val_end:]


def train():
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    model_frame, columns = features.select_features(prepared)
    train_frame, val_frame, test_frame = split_data(model_frame, config.TRAIN_SPLIT)
    if len(train_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/test split")

    lag_column = "lag_24h" if "lag_24h" in columns else "lag_1h"
    actual = test_frame[features.TARGET]
    baseline_prediction = models.seasonal_naive_predict(test_frame, lag_column)
    baseline_metrics = metrics.compute_metrics(actual, baseline_prediction)

    model = models.build_model()
    model.fit(train_frame[columns], train_frame[features.TARGET])
    model_prediction = model.predict(test_frame[columns])
    model_metrics = metrics.compute_metrics(actual, model_prediction)

    importance = pd.DataFrame({"feature": columns, "importance": model.feature_importances_})
    importance = importance.sort_values("importance", ascending=False)

    combined = {}
    for prefix, values in (("baseline", baseline_metrics), ("rf", model_metrics)):
        for key, value in values.items():
            if key != "n":
                combined[f"{prefix}_{key}"] = value

    result = {
        "run_name": "rf_seasonal_naive",
        "params": {
            "model": "RandomForestRegressor",
            "n_estimators": config.RF_N_ESTIMATORS,
            "random_state": config.TRAIN_SEED,
            "train_split": config.TRAIN_SPLIT[0],
            "val_split": config.TRAIN_SPLIT[1],
            "test_split": config.TRAIN_SPLIT[2],
            "baseline_lag": lag_column,
            "n_features": len(columns),
        },
        "metrics": combined,
        "tags": {
            "dataset_version": storage.object_version(config.FEATURES_KEY),
            "row_count": str(len(model_frame)),
            "feature_list": ",".join(columns),
            "seed": str(config.TRAIN_SEED),
            "git_commit": config.GIT_COMMIT,
            "data_source": f"s3://{config.LAKE_BUCKET}/{config.FEATURES_KEY}",
        },
        "model": model,
        "feature_importance": importance,
    }
    run_id, model_version, promoted = mlflow_utils.log_run(result)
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


def batch_inference():
    raw = dataset.load_dataset()
    prepared = features.build_features(raw)
    _, columns = features.select_features(prepared)
    model = mlflow_utils.load_champion()
    version = str(mlflow_utils.champion_version())

    latest = prepared.sort_values(["ba", "ts_utc"]).groupby("ba", sort=False).tail(1).copy()
    target = latest["ts_utc"] + pd.Timedelta(hours=1)
    latest["hour_of_day"] = target.dt.hour.astype(int)
    latest["day_of_week"] = target.dt.dayofweek.astype(int)
    latest["is_weekend"] = target.dt.dayofweek.isin([5, 6]).astype(int)
    latest["month"] = target.dt.month.astype(int)

    prediction = model.predict(latest[columns].fillna(0))
    output = pd.DataFrame(
        {
            "ba": latest["ba"].to_numpy(),
            "ts_utc": target.to_numpy(),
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
