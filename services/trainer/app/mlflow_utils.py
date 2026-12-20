import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from . import config


def setup(experiment=None):
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(experiment or config.MLFLOW_EXPERIMENT)


def champion_version(model_name=None, alias=None):
    client = MlflowClient()
    model_name = model_name or config.MLFLOW_MODEL_NAME
    alias = alias or config.MLFLOW_MODEL_ALIAS
    return client.get_model_version_by_alias(model_name, alias).version


def _is_missing_resource(exc):
    message = str(exc).lower()
    return (
        "does not exist" in message
        or "not found" in message
        or "could not find" in message
    )


def champion_metadata(model_name=None, alias=None):
    client = MlflowClient()
    model_name = model_name or config.MLFLOW_MODEL_NAME
    alias = alias or config.MLFLOW_MODEL_ALIAS
    try:
        version = client.get_model_version_by_alias(model_name, alias)
    except MlflowException as exc:
        if _is_missing_resource(exc):
            return None
        raise
    run = client.get_run(version.run_id)
    return {
        "version": str(version.version),
        "run_id": version.run_id,
        "tags": dict(run.data.tags or {}),
        "metrics": dict(run.data.metrics or {}),
    }


def log_candidate(result, experiment=None):
    setup(experiment)
    with mlflow.start_run(run_name=result["run_name"]) as run:
        mlflow.log_params(result["params"])
        mlflow.set_tags(result["tags"])
        numeric_metrics = {
            key: value
            for key, value in result["metrics"].items()
            if isinstance(value, (int, float))
        }
        mlflow.log_metrics(numeric_metrics)
        mlflow.log_dict(result["metrics"], "metrics.json")
        if result.get("fold_metrics"):
            mlflow.log_dict(result["fold_metrics"], "fold_metrics.json")
        if result.get("feature_importance") is not None:
            mlflow.log_text(
                result["feature_importance"].to_csv(index=False),
                "feature_importance.csv",
            )
        model_info = mlflow.sklearn.log_model(result["model"], artifact_path="model")
        return run.info.run_id, model_info.model_uri


def log_failed_candidate(run_name, tags, params, error, experiment=None):
    setup(experiment)
    with mlflow.start_run(run_name=run_name) as run:
        mlflow.set_tags({**tags, "status": "failed", "error": str(error)})
        mlflow.log_params(params)
        return run.info.run_id


def register_candidate(model_uri, model_name, alias, tags=None):
    registered = mlflow.register_model(model_uri, model_name)
    client = MlflowClient()
    for key, value in (tags or {}).items():
        client.set_model_version_tag(model_name, registered.version, key, str(value))
    client.set_registered_model_alias(model_name, alias, str(registered.version))
    return str(registered.version)


def log_selection(horizon, payload, experiment=None):
    setup(experiment)
    with mlflow.start_run(run_name=f"{horizon}_selection_summary") as run:
        mlflow.set_tags(
            {
                "freq": horizon,
                "selection": "true",
                "promotion_decision": payload.get("promotion_decision", "unknown"),
                "target_is_estimated": str(
                    payload.get("target_provenance", {}).get(
                        "is_estimated", "unknown"
                    )
                ).lower(),
                "evaluation": payload.get("evaluation", {}).get(
                    "method", "unknown"
                ),
            }
        )
        mlflow.log_dict(payload, "selection_summary.json")
        winner = payload.get("selected_candidate")
        if winner:
            mlflow.set_tag("selected_candidate", winner)
        return run.info.run_id


def load_champion(model_name=None, alias=None):
    model_name = model_name or config.MLFLOW_MODEL_NAME
    alias = alias or config.MLFLOW_MODEL_ALIAS
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    return mlflow.pyfunc.load_model(f"models:/{model_name}@{alias}")
