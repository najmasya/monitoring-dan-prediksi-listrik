import pickle
import time

import numpy as np
import pandas as pd
from sklearn.model_selection import TimeSeriesSplit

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


def resolve_fold_count(sample_count, requested, valid_length, min_train):
    if valid_length <= 0:
        raise ValueError("Validation length must be positive")
    if sample_count < min_train + valid_length:
        return 0
    max_folds = (sample_count - min_train) // valid_length
    return max(0, min(requested, max_folds))


def _fold_payload(number, train_frame, valid_frame, time_column):
    return {
        "fold": number,
        "train": train_frame,
        "valid": valid_frame,
        "train_start": train_frame[time_column].min(),
        "train_end": train_frame[time_column].max(),
        "valid_start": valid_frame[time_column].min(),
        "valid_end": valid_frame[time_column].max(),
    }


def rolling_origin_folds(
    frame, time_column, requested_folds, valid_length, min_train
):
    timestamps = pd.Index(frame[time_column].drop_duplicates().sort_values())
    usable_folds = resolve_fold_count(
        len(timestamps), requested_folds, valid_length, min_train
    )
    if usable_folds < 1:
        return []
    if usable_folds == 1:
        split_index = len(timestamps) - valid_length
        return [
            _fold_payload(
                1,
                frame[frame[time_column].isin(timestamps[:split_index])],
                frame[frame[time_column].isin(timestamps[split_index:])],
                time_column,
            )
        ]
    splitter = TimeSeriesSplit(n_splits=usable_folds, test_size=valid_length)
    folds = []
    for number, (train_index, valid_index) in enumerate(
        splitter.split(timestamps), start=1
    ):
        train_times = timestamps[train_index]
        valid_times = timestamps[valid_index]
        folds.append(
            _fold_payload(
                number,
                frame[frame[time_column].isin(train_times)],
                frame[frame[time_column].isin(valid_times)],
                time_column,
            )
        )
    return folds


def horizon_settings(horizon):
    if horizon == "hourly":
        return {
            "horizon": horizon,
            "target": features.TARGET,
            "lag": "lag_1h",
            "time_column": "ts_utc",
            "loader": dataset.load_dataset,
            "prepare": features.build_features,
            "select": features.select_features,
            "baseline_lag": "lag_24h",
            "persistence_lag": "lag_1h",
            "model_name": config.HOURLY_MODEL_NAME,
            "alias": config.HOURLY_MODEL_ALIAS,
            "experiment": config.HOURLY_EXPERIMENT,
            "min_improvement": config.PROMOTION_MIN_IMPROVEMENT,
            "builders": {
                "histgb": models.build_hourly_model,
                "random_forest": models.build_random_forest,
                "gradient_boosting": models.build_gradient_boosting,
            },
        }
    if horizon in ("daily", "daily_avg", "daily_peak"):
        target = features.PEAK_TARGET if horizon == "daily_peak" else features.AVG_TARGET
        prefix = features._target_prefix(target)
        return {
            "horizon": horizon,
            "target": target,
            "lag": f"{prefix}_lag_1d",
            "time_column": "date",
            "loader": dataset.load_daily_dataset,
            "prepare": lambda frame: features.build_daily_features(frame, target),
            "select": lambda frame: features.select_daily_features(frame, target),
            "baseline_lag": f"{prefix}_lag_7d",
            "persistence_lag": f"{prefix}_lag_1d",
            "model_name": (
                config.DAILY_PEAK_MODEL_NAME
                if target == features.PEAK_TARGET
                else config.DAILY_AVG_MODEL_NAME
            ),
            "alias": (
                config.DAILY_PEAK_MODEL_ALIAS
                if target == features.PEAK_TARGET
                else config.DAILY_AVG_MODEL_ALIAS
            ),
            "experiment": config.DAILY_EXPERIMENT,
            "min_improvement": config.PROMOTION_MIN_IMPROVEMENT,
            "builders": {
                "histgb": models.build_daily_model,
                "random_forest": models.build_random_forest,
                "gradient_boosting": models.build_gradient_boosting,
            },
        }
    if horizon in ("weekly", "weekly_avg", "weekly_peak"):
        target = features.PEAK_TARGET if horizon == "weekly_peak" else features.AVG_TARGET
        prefix = features._target_prefix(target)
        return {
            "horizon": horizon,
            "target": target,
            "lag": f"{prefix}_lag_1w",
            "time_column": "date",
            "loader": dataset.load_weekly_dataset,
            "prepare": lambda frame: features.build_weekly_features(frame, target),
            "select": lambda frame: features.select_weekly_features(frame, target),
            "baseline_lag": f"{prefix}_lag_52w",
            "persistence_lag": f"{prefix}_lag_1w",
            "model_name": (
                config.WEEKLY_PEAK_MODEL_NAME
                if target == features.PEAK_TARGET
                else config.WEEKLY_AVG_MODEL_NAME
            ),
            "alias": (
                config.WEEKLY_PEAK_MODEL_ALIAS
                if target == features.PEAK_TARGET
                else config.WEEKLY_AVG_MODEL_ALIAS
            ),
            "experiment": config.WEEKLY_EXPERIMENT,
            "min_improvement": config.PROMOTION_MIN_IMPROVEMENT,
            "builders": {
                "histgb": models.build_weekly_model,
                "random_forest": models.build_random_forest,
                "gradient_boosting": models.build_weekly_gradient_boosting,
            },
        }
    raise ValueError(f"Unknown horizon: {horizon}")


def candidate_specs(horizon):
    settings = horizon_settings(horizon)
    return [
        {
            "name": "histgb_diff",
            "algorithm": "histgb",
            "factory": settings["builders"]["histgb"],
        },
        {
            "name": "random_forest_diff",
            "algorithm": "random_forest",
            "factory": settings["builders"]["random_forest"],
        },
        {
            "name": "gradient_boosting_diff",
            "algorithm": "gradient_boosting",
            "factory": settings["builders"]["gradient_boosting"],
        },
    ]


def _attach_horizon_weather(horizon, frame):
    """Attach mandatory weather features for the given horizon when configured."""
    if horizon == "hourly":
        required = features.WEATHER_FEATURES
        attacher = dataset.attach_hourly_weather
    elif horizon.startswith("daily"):
        required = features.DAILY_WEATHER_FEATURES
        attacher = dataset.attach_daily_weather
    else:
        required = features.WEEKLY_WEATHER_FEATURES
        attacher = dataset.attach_weekly_weather
    if all(col in frame.columns for col in required):
        return frame
    if not config.MINIO_ACCESS_KEY:
        return frame
    return attacher(frame)


def load_horizon_data(horizon):
    settings = horizon_settings(horizon)
    raw = _attach_horizon_weather(horizon, settings["loader"]())
    prepared = settings["prepare"](raw)
    model_frame, columns = settings["select"](prepared)
    train_frame, val_frame, test_frame = split_data(
        model_frame, config.TRAIN_SPLIT, settings["time_column"]
    )
    if len(train_frame) == 0 or len(val_frame) == 0 or len(test_frame) == 0:
        raise ValueError("Not enough rows for the configured train/val/test split")

    rolling_origin = horizon.startswith("weekly")
    if rolling_origin:
        pre_test = pd.concat([train_frame, val_frame], ignore_index=True)
        folds = rolling_origin_folds(
            pre_test,
            settings["time_column"],
            config.WEEKLY_CV_FOLDS,
            config.WEEKLY_CV_VALID_WEEKS,
            config.WEEKLY_CV_MIN_TRAIN_WEEKS,
        )
        if folds:
            evaluation = "rolling_origin"
        else:
            evaluation = "single_split_fallback"
            folds = [
                _fold_payload(
                    1, train_frame, val_frame, settings["time_column"]
                )
            ]
        final_train = pre_test
    else:
        evaluation = "single_split"
        folds = [_fold_payload(1, train_frame, val_frame, settings["time_column"])]
        final_train = train_frame

    return {
        "settings": settings,
        "raw": raw,
        "model_frame": model_frame,
        "columns": columns,
        "train": train_frame,
        "val": val_frame,
        "test": test_frame,
        "folds": folds,
        "final_train": final_train,
        "rolling_origin": rolling_origin,
        "evaluation": evaluation,
        "cv_folds_requested": config.WEEKLY_CV_FOLDS if rolling_origin else None,
        "cv_folds_used": len(folds) if rolling_origin else None,
    }


def delta_target(frame, settings):
    values = frame[settings["target"]].to_numpy(dtype=float)
    return values - frame[settings["lag"]].to_numpy(dtype=float)


def inverse_prediction(frame, prediction, settings):
    return np.asarray(prediction, dtype=float) + frame[settings["lag"]].to_numpy(dtype=float)


def evaluate_frame(model, frame, settings, columns):
    target = frame[settings["target"]]
    prediction = inverse_prediction(frame, model.predict(frame[columns]), settings)
    return {
        "model": metrics.compute_metrics(target, prediction),
        "baseline": metrics.compute_metrics(
            target, models.seasonal_naive_predict(frame, settings["baseline_lag"])
        ),
        "persistence": metrics.compute_metrics(
            target, models.seasonal_naive_predict(frame, settings["persistence_lag"])
        ),
    }


def average_metric_block(blocks):
    averaged = {"n": sum(block["n"] for block in blocks)}
    for key in ("mae", "rmse", "mape", "smape"):
        values = [block[key] for block in blocks if block.get(key) is not None]
        averaged[key] = float(np.mean(values)) if values else None
    return averaged


def combine_evaluations(fold_evaluations, test_evaluation, n_train):
    val_model = average_metric_block([row["model"] for row in fold_evaluations])
    val_baseline = average_metric_block(
        [row["baseline"] for row in fold_evaluations]
    )
    val_persistence = average_metric_block(
        [row["persistence"] for row in fold_evaluations]
    )
    test_model = test_evaluation["model"]
    test_baseline = test_evaluation["baseline"]
    test_persistence = test_evaluation["persistence"]

    combined = {
        "mae": test_model["mae"],
        "rmse": test_model["rmse"],
        "mape": test_model["mape"],
        "smape": test_model["smape"],
        "n_train": n_train,
        "n_val": val_model["n"],
        "n_test": test_model["n"],
    }
    for prefix, values in (
        ("baseline", test_baseline),
        ("persistence", test_persistence),
        ("val_baseline", val_baseline),
        ("val_persistence", val_persistence),
        ("val", val_model),
        ("test", test_model),
    ):
        for key, value in values.items():
            if key != "n" and value is not None:
                combined[f"{prefix}_{key}"] = value
    return combined


def evaluate_candidate_model(model, data):
    settings = data["settings"]
    columns = data["columns"]
    folds = data.get("folds") or [
        _fold_payload(1, data["train"], data["val"], settings["time_column"])
    ]
    fold_evaluations = [
        evaluate_frame(model, fold["valid"], settings, columns) for fold in folds
    ]
    test_evaluation = evaluate_frame(model, data["test"], settings, columns)
    n_train = len(data.get("final_train", data["train"]))
    return combine_evaluations(fold_evaluations, test_evaluation, n_train)


def fold_metric_rows(data, fold_evaluations):
    rows = []
    for fold, evaluation in zip(data.get("folds", []), fold_evaluations):
        row = {
            "fold": fold["fold"],
            "train_start": fold["train_start"].isoformat(),
            "train_end": fold["train_end"].isoformat(),
            "valid_start": fold["valid_start"].isoformat(),
            "valid_end": fold["valid_end"].isoformat(),
            "n": evaluation["model"]["n"],
        }
        for prefix, block in (
            ("", evaluation["model"]),
            ("baseline_", evaluation["baseline"]),
            ("persistence_", evaluation["persistence"]),
        ):
            for key in ("mae", "rmse", "mape", "smape"):
                if block.get(key) is not None:
                    row[f"{prefix}{key}"] = block[key]
        rows.append(row)
    return rows


def candidate_run_result(
    horizon,
    spec,
    model,
    data,
    fit_seconds,
    model_bytes,
    evaluation=None,
    fold_evaluations=None,
):
    settings = data["settings"]
    columns = data["columns"]
    combined = (
        evaluation
        if evaluation is not None
        else evaluate_candidate_model(model, data)
    )
    combined["model_bytes"] = model_bytes
    combined["fit_seconds"] = round(float(fit_seconds), 3)
    importance = getattr(model, "feature_importances_", None)
    feature_importance = (
        pd.DataFrame({"feature": columns, "importance": importance})
        if importance is not None
        else None
    )
    params = {
        "model": type(model).__name__,
        "algorithm": spec["algorithm"],
        "target_mode": "diff",
        "baseline_lag": settings["lag"],
        "n_features": len(columns),
        "random_state": config.TRAIN_SEED,
    }
    if hasattr(model, "n_estimators"):
        params["n_estimators"] = model.n_estimators
    if hasattr(model, "max_iter"):
        params["max_iter"] = model.max_iter

    folds = data.get("folds") or [
        _fold_payload(1, data["train"], data["val"], settings["time_column"])
    ]
    final_train = data.get("final_train", data["train"])
    val_start = min(fold["valid_start"] for fold in folds)
    val_end = max(fold["valid_end"] for fold in folds)
    tags = {
        "dataset_version": storage.object_version(config.DEMAND_MART_KEY),
        "row_count": str(len(data["model_frame"])),
        "feature_list": ",".join(columns),
        "seed": str(config.TRAIN_SEED),
        "git_commit": config.GIT_COMMIT,
        "freq": horizon,
        "target": settings["target"],
        "candidate": spec["name"],
        "algorithm": spec["algorithm"],
        "target_mode": "diff",
        "model_bytes": str(model_bytes),
        "train_start": final_train[settings["time_column"]].min().isoformat(),
        "train_end": final_train[settings["time_column"]].max().isoformat(),
        "val_start": val_start.isoformat(),
        "val_end": val_end.isoformat(),
        "test_start": data["test"][settings["time_column"]].min().isoformat(),
        "test_end": data["test"][settings["time_column"]].max().isoformat(),
        "train_rows": str(len(final_train)),
        "val_rows": str(sum(len(fold["valid"]) for fold in folds)),
        "test_rows": str(len(data["test"])),
        "data_source": f"s3://{config.LAKE_BUCKET}/{config.DEMAND_MART_KEY}",
        "evaluation": data.get("evaluation", "single_split"),
        "target_source": dataset.TARGET_PROVENANCE["source"],
        "target_is_estimated": str(
            dataset.TARGET_PROVENANCE["is_estimated"]
        ).lower(),
        "target_estimation_method": dataset.TARGET_PROVENANCE[
            "estimation_method"
        ],
    }
    if data.get("cv_folds_requested") is not None:
        tags["cv_folds_requested"] = str(data["cv_folds_requested"])
    if data.get("cv_folds_used") is not None:
        tags["cv_folds_used"] = str(data["cv_folds_used"])

    result = {
        "run_name": f"{horizon}_{spec['name']}",
        "params": params,
        "metrics": combined,
        "tags": tags,
        "model": model,
        "feature_importance": feature_importance,
    }
    if fold_evaluations is not None:
        result["fold_metrics"] = fold_metric_rows(data, fold_evaluations)
    return result


def parse_timestamp(value):
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    return timestamp


def champion_train_end(tags):
    explicit = tags.get("train_end")
    if explicit:
        return parse_timestamp(explicit), "tag"
    val_end = tags.get("val_end")
    val_start = tags.get("val_start")
    if (tags.get("evaluation") == "rolling_origin" or tags.get("cv_folds_used")):
        if val_end:
            return parse_timestamp(val_end), "inferred_val_end"
    if val_start:
        return parse_timestamp(val_start), "inferred_val_start"
    return None, "unknown"


def _champion_eval_columns(model, default_columns, frame):
    """Resolve the feature columns expected by a loaded champion model."""
    expected = None
    metadata = getattr(model, "metadata", None)
    if metadata is not None and hasattr(metadata, "get_input_schema"):
        schema = metadata.get_input_schema()
        if schema is not None and getattr(schema, "inputs", None):
            names = [col.name for col in schema.inputs if getattr(col, "name", None)]
            if names:
                expected = names
    if expected is None:
        inner = getattr(getattr(model, "_model_impl", None), "sklearn_model", model)
        raw_names = getattr(inner, "feature_names_in_", None)
        if raw_names is not None:
            expected = list(raw_names)
    if expected and set(expected).issubset(frame.columns):
        return expected
    return default_columns


def evaluate_champion(data):
    settings = data["settings"]
    metadata = mlflow_utils.champion_metadata(
        settings["model_name"], settings["alias"]
    )
    if metadata is None:
        return None
    try:
        columns = data["columns"]
        model = mlflow_utils.load_champion(settings["model_name"], settings["alias"])
        eval_columns = _champion_eval_columns(model, columns, data["test"])
        folds = data.get("folds") or [
            _fold_payload(1, data["train"], data["val"], settings["time_column"])
        ]
        fold_evaluations = [
            evaluate_frame(model, fold["valid"], settings, eval_columns)
            for fold in folds
        ]
        test_evaluation = evaluate_frame(
            model, data["test"], settings, eval_columns
        )
        combined = combine_evaluations(
            fold_evaluations, test_evaluation, len(data.get("final_train", data["train"]))
        )
    except Exception as exc:
        raise RuntimeError(
            "Failed to evaluate the current champion; refusing to promote "
            "without a champion comparison"
        ) from exc
    train_end, train_end_source = champion_train_end(metadata["tags"])
    return {
        "name": "current_champion",
        "algorithm": metadata["tags"].get("algorithm", "unknown"),
        "version": metadata["version"],
        "run_id": metadata["run_id"],
        "tags": metadata["tags"],
        "metrics": combined,
        "val_mae": combined["val_mae"],
        "test_mae": combined["test_mae"],
        "train_end": train_end.isoformat() if train_end is not None else None,
        "train_end_source": train_end_source,
        "fold_metrics": fold_metric_rows(data, fold_evaluations),
    }


def comparison_folds(candidate, champion):
    if (
        champion is None
        or not champion.get("fold_metrics")
        or not candidate.get("fold_metrics")
    ):
        return None, False
    candidate_folds = {
        row["fold"]: row for row in candidate.get("fold_metrics") or []
    }
    champion_folds = {
        row["fold"]: row for row in champion.get("fold_metrics") or []
    }
    common = sorted(set(candidate_folds) & set(champion_folds))
    if not common:
        return [], False

    cutoff = champion.get("train_end")
    if cutoff is not None:
        cutoff_timestamp = parse_timestamp(cutoff)
        selected = [
            number
            for number in common
            if parse_timestamp(candidate_folds[number]["valid_start"])
            > cutoff_timestamp
        ]
        if selected:
            return selected, False
    return common, True


def fold_mae(candidate, fold_numbers):
    rows = {
        row["fold"]: row for row in candidate.get("fold_metrics") or []
    }
    values = [rows[number]["mae"] for number in fold_numbers if rows.get(number)]
    return float(np.mean(values)) if values else None


def select_candidate(horizon, candidates, champion):
    settings = horizon_settings(horizon)
    eligible = []
    for candidate in candidates:
        reasons = []
        if candidate.get("status") != "ok":
            candidate["promotion_eligible"] = False
            candidate["promotion_reasons"] = [
                candidate.get("error") or "candidate did not finish successfully"
            ]
            continue
        if candidate["model_bytes"] > config.PROMOTION_MAX_MODEL_BYTES:
            reasons.append(
                f"model size {candidate['model_bytes']} exceeds limit "
                f"{config.PROMOTION_MAX_MODEL_BYTES}"
            )
        baseline_mae = candidate["metrics"].get("val_persistence_mae")
        if baseline_mae is not None and candidate["val_mae"] > baseline_mae * (
            1 - settings["min_improvement"]
        ):
            reasons.append("candidate does not beat persistence baseline")
        if champion is not None:
            selected_folds, overlap_risk = comparison_folds(candidate, champion)
            comparison_candidate_mae = candidate["val_mae"]
            comparison_champion_mae = champion["val_mae"]
            if selected_folds:
                selected_candidate_mae = fold_mae(candidate, selected_folds)
                selected_champion_mae = fold_mae(champion, selected_folds)
                if (
                    selected_candidate_mae is not None
                    and selected_champion_mae is not None
                ):
                    comparison_candidate_mae = selected_candidate_mae
                    comparison_champion_mae = selected_champion_mae
                else:
                    overlap_risk = True
            elif selected_folds == []:
                overlap_risk = True
            candidate["comparison_folds"] = selected_folds
            candidate["champion_val_overlap_risk"] = overlap_risk
            candidate["champion_train_end"] = champion.get("train_end")
            candidate["comparison_val_mae"] = comparison_candidate_mae
            candidate["champion_comparison_val_mae"] = comparison_champion_mae
            if comparison_candidate_mae > comparison_champion_mae * (
                1 - config.PROMOTION_MIN_IMPROVEMENT
            ):
                reasons.append(
                    "validation MAE improvement is below "
                    f"{config.PROMOTION_MIN_IMPROVEMENT:.0%}"
                )
        candidate["promotion_eligible"] = not reasons
        candidate["promotion_reasons"] = reasons
        if not reasons:
            eligible.append(candidate)
    if not eligible:
        return None, "no candidate passed the promotion gate"
    winner = min(
        eligible,
        key=lambda candidate: (
            candidate["val_mae"],
            candidate["model_bytes"],
            candidate["fit_seconds"],
        ),
    )
    return winner, "candidate passed the promotion gate"


def evaluate_candidate_folds(spec, data):
    settings = data["settings"]
    columns = data["columns"]
    fold_evaluations = []
    for fold in data["folds"]:
        model = spec["factory"]()
        model.fit(
            fold["train"][columns], delta_target(fold["train"], settings)
        )
        fold_evaluations.append(
            evaluate_frame(model, fold["valid"], settings, columns)
        )

    final_model = spec["factory"]()
    started = time.monotonic()
    final_model.fit(
        data["final_train"][columns], delta_target(data["final_train"], settings)
    )
    fit_seconds = time.monotonic() - started
    model_bytes = len(pickle.dumps(final_model))
    test_evaluation = evaluate_frame(
        final_model, data["test"], settings, columns
    )
    combined = combine_evaluations(
        fold_evaluations, test_evaluation, len(data["final_train"])
    )
    return final_model, fit_seconds, model_bytes, combined, fold_evaluations


def train_horizon(horizon):
    data = load_horizon_data(horizon)
    settings = data["settings"]
    columns = data["columns"]
    champion = evaluate_champion(data)
    candidates = []

    for spec in candidate_specs(horizon):
        try:
            if data.get("rolling_origin"):
                (
                    model,
                    fit_seconds,
                    model_bytes,
                    evaluation,
                    fold_evaluations,
                ) = evaluate_candidate_folds(spec, data)
                result = candidate_run_result(
                    horizon,
                    spec,
                    model,
                    data,
                    fit_seconds,
                    model_bytes,
                    evaluation=evaluation,
                    fold_evaluations=fold_evaluations,
                )
            else:
                model = spec["factory"]()
                started = time.monotonic()
                model.fit(
                    data["train"][columns], delta_target(data["train"], settings)
                )
                fit_seconds = time.monotonic() - started
                model_bytes = len(pickle.dumps(model))
                result = candidate_run_result(
                    horizon, spec, model, data, fit_seconds, model_bytes
                )
            run_id, model_uri = mlflow_utils.log_candidate(
                result, experiment=settings["experiment"]
            )
            candidates.append(
                {
                    "name": spec["name"],
                    "algorithm": spec["algorithm"],
                    "status": "ok",
                    "run_id": run_id,
                    "model_uri": model_uri,
                    "tags": result["tags"],
                    "metrics": result["metrics"],
                    "val_mae": result["metrics"]["val_mae"],
                    "test_mae": result["metrics"]["test_mae"],
                    "model_bytes": model_bytes,
                    "fit_seconds": result["metrics"]["fit_seconds"],
                    "fold_metrics": result.get("fold_metrics"),
                }
            )
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            run_id = None
            try:
                run_id = mlflow_utils.log_failed_candidate(
                    f"{horizon}_{spec['name']}",
                    tags={
                        "freq": horizon,
                        "candidate": spec["name"],
                        "algorithm": spec["algorithm"],
                    },
                    params={
                        "candidate": spec["name"],
                        "algorithm": spec["algorithm"],
                    },
                    error=error,
                    experiment=settings["experiment"],
                )
            except Exception:
                run_id = None
            candidates.append(
                {
                    "name": spec["name"],
                    "algorithm": spec["algorithm"],
                    "status": "error",
                    "run_id": run_id,
                    "model_uri": None,
                    "tags": {},
                    "metrics": {},
                    "val_mae": None,
                    "test_mae": None,
                    "model_bytes": 0,
                    "fit_seconds": 0.0,
                    "error": error,
                }
            )

    winner, reason = select_candidate(horizon, candidates, champion)
    promoted = False
    selected_version = None
    if winner is not None and config.PROMOTION_AUTO:
        model_tags = {
            "algorithm": winner["algorithm"],
            "freq": horizon,
            "target": settings["target"],
            "selected_by": "automatic_promotion_gate",
            "selection_run_id": winner["run_id"],
            "target_provenance": dataset.TARGET_PROVENANCE["tag"],
            "target_is_estimated": str(
                dataset.TARGET_PROVENANCE["is_estimated"]
            ).lower(),
            "target_estimation_method": dataset.TARGET_PROVENANCE[
                "estimation_method"
            ],
            "evaluation": winner["tags"].get(
                "evaluation", data.get("evaluation", "single_split")
            ),
            "cv_folds_used": winner["tags"].get("cv_folds_used", ""),
        }
        for key in (
            "target_source",
            "dataset_version",
            "train_start",
            "train_end",
            "val_start",
            "val_end",
            "test_start",
            "test_end",
            "train_rows",
        ):
            value = winner["tags"].get(key)
            if value:
                model_tags[key] = value
        selected_version = mlflow_utils.register_candidate(
            winner["model_uri"],
            settings["model_name"],
            settings["alias"],
            tags=model_tags,
        )
        promoted = True

    champion_after = champion
    if promoted:
        champion_after = {
            "name": "current_champion",
            "algorithm": winner["algorithm"],
            "version": selected_version,
            "run_id": winner["run_id"],
            "tags": winner["tags"],
            "metrics": winner["metrics"],
            "val_mae": winner["val_mae"],
            "test_mae": winner["test_mae"],
            "train_end": winner["tags"].get("train_end"),
            "train_end_source": "tag",
            "fold_metrics": winner.get("fold_metrics"),
        }

    payload = {
        "horizon": horizon,
        "model_name": settings["model_name"],
        "alias": settings["alias"],
        "policy": {
            "auto": config.PROMOTION_AUTO,
            "min_improvement": config.PROMOTION_MIN_IMPROVEMENT,
            "max_model_bytes": config.PROMOTION_MAX_MODEL_BYTES,
        },
        "evaluation": {
            "method": data.get("evaluation", "single_split"),
            "rolling_origin": data.get("rolling_origin", False),
            "cv_folds_requested": data.get("cv_folds_requested"),
            "cv_folds_used": data.get("cv_folds_used"),
            "folds": [
                {
                    "fold": fold["fold"],
                    "train_start": fold["train_start"].isoformat(),
                    "train_end": fold["train_end"].isoformat(),
                    "valid_start": fold["valid_start"].isoformat(),
                    "valid_end": fold["valid_end"].isoformat(),
                }
                for fold in data.get("folds", [])
            ],
        },
        "target_provenance": dataset.TARGET_PROVENANCE,
        "champion_before": champion,
        "champion_after": champion_after,
        "selected_candidate": winner["name"] if winner else None,
        "promotion_decision": "promoted" if promoted else "kept_champion",
        "selection_reason": reason,
        "candidates": [
            {
                "name": candidate["name"],
                "algorithm": candidate["algorithm"],
                "status": candidate["status"],
                "error": candidate.get("error"),
                "run_id": candidate["run_id"],
                "val_mae": candidate["val_mae"],
                "test_mae": candidate["test_mae"],
                "model_bytes": candidate["model_bytes"],
                "fit_seconds": candidate["fit_seconds"],
                "promotion_eligible": candidate["promotion_eligible"],
                "promotion_reasons": candidate["promotion_reasons"],
                "fold_metrics": candidate.get("fold_metrics"),
                "comparison_folds": candidate.get("comparison_folds"),
                "comparison_val_mae": candidate.get("comparison_val_mae"),
                "champion_comparison_val_mae": candidate.get(
                    "champion_comparison_val_mae"
                ),
                "champion_val_overlap_risk": candidate.get(
                    "champion_val_overlap_risk"
                ),
                "champion_train_end": candidate.get("champion_train_end"),
            }
            for candidate in candidates
        ],
    }
    mlflow_utils.log_selection(horizon, payload, experiment=settings["experiment"])

    selected = winner or champion
    return {
        "status": "success",
        "horizon": horizon,
        "run_id": selected["run_id"] if selected else None,
        "model_version": selected_version
        or (champion["version"] if champion else None),
        "promoted_to_champion": promoted,
        "selected_candidate": winner["name"] if winner else None,
        "selection_reason": reason,
        "champion": champion_after,
        "candidates": payload["candidates"],
        "evaluation": payload["evaluation"],
        "target_provenance": dataset.TARGET_PROVENANCE,
        "rows": {
            "raw": len(data["raw"]),
            "model": len(data["model_frame"]),
            "train": len(data.get("final_train", data["train"])),
            "val": sum(
                len(fold["valid"]) for fold in data.get("folds", [])
            )
            or len(data["val"]),
            "test": len(data["test"]),
            "folds": len(data.get("folds", [])),
        },
        "features": columns,
        "metrics": selected["metrics"] if selected else None,
    }


def train():
    return train_horizon("hourly")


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
    raw = _attach_horizon_weather("hourly", dataset.load_dataset())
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
    raw = _attach_horizon_weather("hourly", dataset.load_dataset())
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
    extended = _attach_horizon_weather("hourly", extended)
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


def train_daily():
    return {
        "status": "success",
        "avg_demand_mw": train_horizon("daily_avg"),
        "peak_demand_mw": train_horizon("daily_peak"),
    }


def _period_target_rows(raw, settings, step):
    target_name = settings["target"]
    latest = (
        raw.dropna(subset=[target_name])
        .sort_values(["ba", "date"])
        .groupby("ba", sort=False)
        .tail(1)[["ba", "date"]]
        .copy()
    )
    if latest.empty:
        raise ValueError(f"No valid {settings['horizon']} demand observations available")
    target_dates = latest.assign(date=latest["date"] + step)
    future = target_dates.assign(**{target_name: np.nan})
    extended = pd.concat(
        [raw[["ba", "date", target_name]], future], ignore_index=True
    ).drop_duplicates(["ba", "date"], keep="last")
    extended = _attach_horizon_weather(settings["horizon"], extended)
    prepared = settings["prepare"](extended)
    _, columns = settings["select"](prepared)
    rows = prepared.merge(target_dates, on=["ba", "date"], how="inner")
    rows, skipped = filter_inference_rows(rows, columns, time_column="date")
    return rows, columns, skipped


def _period_forecast(period):
    is_daily = period == "daily"
    raw = dataset.load_daily_dataset() if is_daily else dataset.load_weekly_dataset()
    step = pd.Timedelta(days=1 if is_daily else 7)
    hours = 24.0 if is_daily else 168.0
    key = config.DAILY_FORECAST_KEY if is_daily else config.WEEKLY_FORECAST_KEY
    settings_by_target = {
        "avg": horizon_settings(f"{period}_avg"),
        "peak": horizon_settings(f"{period}_peak"),
    }
    identities = {}
    predictions = []
    skipped = []
    for target_kind, settings in settings_by_target.items():
        model = mlflow_utils.load_champion(settings["model_name"], settings["alias"])
        version = str(
            mlflow_utils.champion_version(settings["model_name"], settings["alias"])
        )
        identities[target_kind] = {
            "model_name": settings["model_name"],
            "model_alias": settings["alias"],
            "model_version": version,
        }
        rows, columns, target_skipped = _period_target_rows(raw, settings, step)
        skipped.extend(target_skipped)
        if rows.empty:
            continue
        validate_inference_features(rows, columns, time_column="date")
        prediction = inverse_prediction(rows, model.predict(rows[columns]), settings)
        predictions.append(
            rows[["ba", "date"]].assign(
                **{f"predicted_{target_kind}_demand_mw": prediction}
            )
        )

    if len(predictions) != 2:
        return {
            "status": "skipped",
            "models": identities,
            "count": 0,
            "skipped": skipped,
            "reason": f"Insufficient recent history for {period} inference features",
        }
    merged = predictions[0].merge(predictions[1], on=["ba", "date"], how="inner")
    if merged.empty:
        return {
            "status": "skipped",
            "models": identities,
            "count": 0,
            "skipped": skipped,
            "reason": f"No common {period} forecast rows for both targets",
        }
    # Independent models can cross; enforce the physical constraint for serving.
    merged["predicted_peak_demand_mw"] = np.maximum(
        merged["predicted_peak_demand_mw"], merged["predicted_avg_demand_mw"]
    )
    output = merged.assign(
        input_record_id=[
            f"demand_{period}:{ba}:{date.date().isoformat()}"
            for ba, date in zip(merged["ba"], merged["date"])
        ],
        predicted_at=pd.Timestamp.now(tz="UTC"),
        status="success",
        predicted_total_energy_mwh=merged["predicted_avg_demand_mw"] * hours,
        avg_model_name=identities["avg"]["model_name"],
        avg_model_alias=identities["avg"]["model_alias"],
        avg_model_version=identities["avg"]["model_version"],
        peak_model_name=identities["peak"]["model_name"],
        peak_model_alias=identities["peak"]["model_alias"],
        peak_model_version=identities["peak"]["model_version"],
    )
    storage.write_parquet(output, key)
    return {
        "status": "success",
        "models": identities,
        "count": len(output),
        "target_date": output["date"].max().isoformat(),
        "skipped": skipped,
        "predictions": output.to_dict("records"),
    }


def daily_forecast():
    return _period_forecast("daily")


def train_weekly():
    return {
        "status": "success",
        "avg_demand_mw": train_horizon("weekly_avg"),
        "peak_demand_mw": train_horizon("weekly_peak"),
    }


def weekly_forecast():
    return _period_forecast("weekly")


def forecast_all():
    return {
        "status": "success",
        "hourly": hourly_forecast(),
        "daily": daily_forecast(),
        "weekly": weekly_forecast(),
    }


def train_hourly_histgb():
    return train_horizon("hourly")
