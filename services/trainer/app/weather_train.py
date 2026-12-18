"""Retrospective one-hour-ahead comparison using only lagged Gold weather."""

import argparse
import itertools
import json
import re

import numpy as np
import pandas as pd

from . import config, dataset, features, jobs, metrics, mlflow_utils, models, storage


EXPERIMENT = "demand_forecasting_hourly_weather"
MODEL_NAME = "demand_hourly_weather_forecaster"
MODEL_ALIAS = "champion_weather"
GOLD_PREFIX = "gold/batch/features/weather_demand_hourly/zone=ID/"
MONTHLY_PARTITION = re.compile(re.escape(GOLD_PREFIX) + r"month=[0-9]{4}-(0[1-9]|1[0-2])/data\.parquet")
WEATHER_METRICS = ("temperature_2m", "relative_humidity_2m", "precipitation")
WEATHER_FEATURES = {metric: f"{metric}_lag_24h" for metric in WEATHER_METRICS}
TEMPERATURE = WEATHER_METRICS[0]
COVERAGE = f"{TEMPERATURE}_coverage"
WEATHER_FEATURE = WEATHER_FEATURES[TEMPERATURE]
LIVE_WEATHER_FEATURES = {
    WEATHER_FEATURES["temperature_2m"],
    WEATHER_FEATURES["relative_humidity_2m"],
}
MIN_COVERAGE = 0.8
ZONE = "ID"
LAG = "lag_1h"


def candidate_features(columns):
    candidates = {"baseline": columns}
    for size in range(1, len(WEATHER_METRICS) + 1):
        for metrics_used in itertools.combinations(WEATHER_METRICS, size):
            name = "_".join(metric.removesuffix("_2m") for metric in metrics_used)
            candidates[name] = columns + [WEATHER_FEATURES[metric] for metric in metrics_used]
    return candidates


def load_weather():
    pages = storage.get_client().get_paginator("list_objects_v2").paginate(
        Bucket=config.LAKE_BUCKET, Prefix=GOLD_PREFIX
    )
    keys = sorted(
        item["Key"]
        for page in pages
        for item in page.get("Contents", [])
        if MONTHLY_PARTITION.fullmatch(item["Key"])
    )
    if not keys:
        raise ValueError(f"No Gold weather partitions under s3://{config.LAKE_BUCKET}/{GOLD_PREFIX}")
    required = ["zone", "datetime"] + [
        column for metric in WEATHER_METRICS for column in (metric, f"{metric}_coverage")
    ]
    partitions = []
    for key in keys:
        frame = storage.read_parquet(key)
        missing = set(required) - set(frame.columns)
        if missing:
            raise ValueError(f"Gold weather partition {key} is missing columns: {sorted(missing)}")
        partitions.append(frame[required])
    return pd.concat(partitions, ignore_index=True)


def prepare_frame(demand, weather):
    demand = demand.loc[demand["ba"].eq(ZONE), ["ba", "ts_utc", features.TARGET]].copy()
    weather_columns = [
        column for metric in WEATHER_METRICS for column in (metric, f"{metric}_coverage")
    ]
    weather = weather.loc[weather["zone"].eq(ZONE), ["datetime", *weather_columns]].copy()
    for frame, column in ((demand, "ts_utc"), (weather, "datetime")):
        stamp = pd.to_datetime(frame[column], utc=True)
        if stamp.isna().any() or stamp.ne(stamp.dt.floor("h")).any() or stamp.duplicated().any():
            raise ValueError(f"Expected unique, exact UTC hours for ID {column}")
        frame[column] = stamp

    demand[features.TARGET] = demand[features.TARGET].where(np.isfinite(demand[features.TARGET]))
    baseline, columns = features.select_features(features.build_features(demand))
    source_hours = baseline["ts_utc"] - pd.Timedelta(hours=24)
    for metric in WEATHER_METRICS:
        coverage = f"{metric}_coverage"
        eligible = weather.loc[
            np.isfinite(weather[metric])
            & np.isfinite(weather[coverage])
            & weather[coverage].ge(MIN_COVERAGE)
        ].set_index("datetime")[metric]
        # Look up the source hour, regardless of gaps or month boundaries.
        baseline[WEATHER_FEATURES[metric]] = source_hours.map(eligible)
    return (
        baseline.dropna(subset=list(WEATHER_FEATURES.values())).sort_values("ts_utc").reset_index(drop=True),
        columns,
    )


def fit_delta(train, columns):
    model = models.build_hourly_model()
    model.fit(train[columns], train[features.TARGET] - train[LAG])
    return model


def score(frame, model=None, columns=None):
    prediction = frame[LAG].to_numpy(dtype=float)
    if model is not None:
        prediction = prediction + model.predict(frame[columns])
    return metrics.compute_metrics(frame[features.TARGET], prediction)


def select_winner(evaluation):
    candidates = [name for name in evaluation if name not in ("baseline", "persistence")]
    valid = [
        name for name in candidates
        if evaluation[name]["val"]["mae"] is not None and np.isfinite(evaluation[name]["val"]["mae"])
    ]
    if not valid:
        raise ValueError("No weather candidate has a finite validation MAE")
    return min(valid, key=lambda name: (evaluation[name]["val"]["mae"], name))


def beats_controls(evaluation, counts, candidate):
    for split, count in counts.items():
        blocks = [evaluation[name][split] for name in (candidate, "baseline", "persistence")]
        if any(block["n"] != count or block["mae"] is None or not np.isfinite(block["mae"]) for block in blocks):
            return False
        if not all(blocks[0]["mae"] < control["mae"] for control in blocks[1:]):
            return False
    return True


def run(promote=False):
    frame, columns = prepare_frame(dataset.load_dataset(), load_weather())
    ratios = config.TRAIN_SPLIT
    if len(ratios) != 3 or not all(0 < ratio < 1 for ratio in ratios) or not np.isclose(sum(ratios), 1):
        raise ValueError("TRAIN_SPLIT must contain three positive ratios summing to 1")
    train, val, test = jobs.split_data(frame, ratios)
    if any(part.empty for part in (train, val, test)):
        raise ValueError("Not enough paired ID rows for the configured train/val/test split")

    held_out = {"val": val, "test": test}
    counts = {name: len(part) for name, part in held_out.items()}
    feature_lists = candidate_features(columns)
    fitted = {name: fit_delta(train, cols) for name, cols in feature_lists.items()}
    evaluation = {
        name: {split: score(part, fitted[name], cols) for split, part in held_out.items()}
        for name, cols in feature_lists.items()
    }
    evaluation["persistence"] = {name: score(part) for name, part in held_out.items()}
    winner = select_winner(evaluation)
    gate_passed = beats_controls(evaluation, counts, winner)

    tags = {"freq": "hourly", "zone": ZONE, "target_mode": "diff", "horizon": "one_step"}
    params = {
        "seed": config.TRAIN_SEED,
        "max_iter": config.HOURLY_HISTGB_ITER,
        "train_split": ",".join(map(str, ratios)),
        "demand_key": config.DEMAND_MART_KEY,
        "weather_prefix": GOLD_PREFIX,
        "weather_metrics": ",".join(WEATHER_METRICS),
        "min_weather_coverage": MIN_COVERAGE,
        "weather_lag_hours": 24,
    }
    for name, part in {"train": train, **held_out}.items():
        params.update({
            f"{name}_rows": len(part),
            f"{name}_start": part["ts_utc"].min().isoformat(),
            f"{name}_end": part["ts_utc"].max().isoformat(),
        })

    run_ids = {}
    version = None
    for name, cols in feature_lists.items():
        run_tags = {**tags, "feature_list": ",".join(cols), "candidate": name}
        results = {name: evaluation[name]}
        if name == winner:
            run_tags.update({
                "paired_baseline_run_id": run_ids["baseline"],
                "ablation_winner": "true",
                "promotion_requested": str(promote).lower(),
                "promotion_gate_passed": str(gate_passed).lower(),
            })
            results = evaluation
        run_ids[name], model_uri = mlflow_utils.log_candidate({
            "run_name": f"histgb_diff_{name}", "model": fitted[name], "tags": run_tags,
            "params": params,
            "metrics": {
                f"{split}_{'' if candidate == name else candidate + '_'}{key}": value
                for candidate, splits in results.items()
                for split, block in splits.items()
                for key, value in block.items()
            },
        }, experiment=EXPERIMENT)
        weather_columns = set(cols) - set(columns)
        live_compatible = bool(weather_columns) and weather_columns <= LIVE_WEATHER_FEATURES
        if name == winner and promote and gate_passed and live_compatible:
            version = mlflow_utils.register_candidate(model_uri, MODEL_NAME, MODEL_ALIAS, tags=run_tags)

    return {
        "metrics": evaluation,
        "run_ids": run_ids,
        "winner": winner,
        "promotion_requested": promote,
        "promotion_gate_passed": gate_passed,
        "promotion_live_compatible": (
            bool(set(feature_lists[winner]) - set(columns))
            and set(feature_lists[winner]) - set(columns) <= LIVE_WEATHER_FEATURES
        ),
        "registered_version": version,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--promote", action="store_true",
        help="Register the validation winner only when it beats both controls and is live-compatible.",
    )
    args = parser.parse_args(argv)
    print(json.dumps(run(promote=args.promote), indent=2))


if __name__ == "__main__":
    main()
