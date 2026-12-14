"""Export the registered hourly champion's original held-out predictions."""

import json

import mlflow
import numpy as np
import pandas as pd

from . import config, dataset, features, metrics, mlflow_utils, storage

OUTPUT_KEY = "gold/marts/forecast_test_accuracy.parquet"


def select_test(frame, tags):
    train_end, val_end, start, end = (
        pd.to_datetime(tags[key], utc=True) for key in ("train_end", "val_end", "test_start", "test_end")
    )
    if not train_end < val_end < start <= end:
        raise ValueError("Held-out period overlaps training or validation")
    test = frame.loc[frame["ts_utc"].between(start, end)].copy()
    if (test.empty or len(test) != int(tags["test_rows"])
            or test["ts_utc"].min() != start or test["ts_utc"].max() != end):
        raise ValueError("Held-out rows do not match MLflow split metadata")
    return test


def run():
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    name, alias = config.HOURLY_MODEL_NAME, config.HOURLY_MODEL_ALIAS
    metadata = mlflow_utils.champion_metadata(name, alias)
    if not metadata:
        raise ValueError("No registered champion")
    tags = metadata["tags"]
    version = tags["dataset_version"]
    if tags["data_source"] != f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}":
        raise ValueError("Demand mart URI does not match the training run")
    if storage.object_version(config.DEMAND_MART_KEY) != version:
        raise ValueError("Demand mart does not match the training version")
    frame, columns = features.select_features(features.build_features(dataset.load_dataset()))
    if storage.object_version(config.DEMAND_MART_KEY) != version:
        raise ValueError("Demand mart changed during evaluation")
    if tags["target_mode"] != "diff" or tags["feature_list"].split(",") != columns:
        raise ValueError("Model does not match the hourly demand delta feature contract")
    test = select_test(frame, tags)
    model = mlflow.pyfunc.load_model(f"models:/{name}/{metadata['version']}")
    predicted = np.asarray(model.predict(test[columns]), dtype=float) + test["lag_1h"].to_numpy()
    actual = test[features.TARGET].to_numpy(dtype=float)
    if predicted.shape != actual.shape or not (np.isfinite(predicted).all() and np.isfinite(actual).all()):
        raise ValueError("Invalid held-out predictions or actual values")
    output = test[["ba", "ts_utc"]].assign(
        model_version=f"{name} v{metadata['version']} (test)",
        actual=actual, predicted=predicted, abs_error=np.abs(actual - predicted),
    )
    storage.write_parquet(output, OUTPUT_KEY)
    return {"run_id": metadata["run_id"], "start": tags["test_start"], "end": tags["test_end"],
            "key": OUTPUT_KEY, **metrics.compute_metrics(actual, predicted)}


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
