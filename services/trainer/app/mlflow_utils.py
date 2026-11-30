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


def load_champion(model_name=None, alias=None):
    model_name = model_name or config.MLFLOW_MODEL_NAME
    alias = alias or config.MLFLOW_MODEL_ALIAS
    setup()
    return mlflow.pyfunc.load_model(f"models:/{model_name}@{alias}")


def promote(
    version,
    metrics,
    model_name=None,
    alias=None,
    metric_key="rf_mae",
    baseline_mae=None,
    min_improvement=0.0,
):
    client = MlflowClient()
    model_name = model_name or config.MLFLOW_MODEL_NAME
    alias = alias or config.MLFLOW_MODEL_ALIAS
    current_mae = None
    has_champion = True
    try:
        current = client.get_model_version_by_alias(model_name, alias)
        current_run = client.get_run(current.run_id)
        current_mae = current_run.data.metrics.get(metric_key)
    except MlflowException:
        has_champion = False

    candidate_mae = metrics.get(metric_key)
    beats_baseline = (
        baseline_mae is None
        or candidate_mae is None
        or candidate_mae <= baseline_mae * (1 - min_improvement)
    )
    should_promote = beats_baseline and (
        not has_champion
        or (candidate_mae is not None and (current_mae is None or candidate_mae <= current_mae))
    )
    if should_promote:
        client.set_registered_model_alias(model_name, alias, str(version))
    return should_promote


def log_run(
    result,
    model_name=None,
    experiment=None,
    metric_key="rf_mae",
    alias=None,
    baseline_mae=None,
    min_improvement=0.0,
):
    setup(experiment)
    model_name = model_name or config.MLFLOW_MODEL_NAME
    with mlflow.start_run(run_name=result["run_name"]) as run:
        mlflow.log_params(result["params"])
        mlflow.set_tags(result["tags"])
        numeric_metrics = {key: value for key, value in result["metrics"].items() if isinstance(value, (int, float))}
        mlflow.log_metrics(numeric_metrics)
        mlflow.log_dict(result["metrics"], "metrics.json")
        if result.get("feature_importance") is not None:
            mlflow.log_text(result["feature_importance"].to_csv(index=False), "feature_importance.csv")
        model_info = mlflow.sklearn.log_model(result["model"], artifact_path="model")
        registered = mlflow.register_model(model_info.model_uri, model_name)
        promoted = promote(
            registered.version,
            result["metrics"],
            model_name,
            alias,
            metric_key,
            baseline_mae,
            min_improvement,
        )
        return run.info.run_id, registered.version, promoted
