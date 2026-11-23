import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from . import config


def setup():
    mlflow.set_tracking_uri(config.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(config.MLFLOW_EXPERIMENT)


def champion_version():
    client = MlflowClient()
    return client.get_model_version_by_alias(config.MLFLOW_MODEL_NAME, config.MLFLOW_MODEL_ALIAS).version


def load_champion():
    setup()
    return mlflow.pyfunc.load_model(f"models:/{config.MLFLOW_MODEL_NAME}@{config.MLFLOW_MODEL_ALIAS}")


def promote(version, metrics):
    client = MlflowClient()
    current_mae = None
    has_champion = True
    try:
        current = client.get_model_version_by_alias(config.MLFLOW_MODEL_NAME, config.MLFLOW_MODEL_ALIAS)
        current_run = client.get_run(current.run_id)
        current_mae = current_run.data.metrics.get("rf_mae")
    except MlflowException:
        has_champion = False

    candidate_mae = metrics.get("rf_mae")
    should_promote = not has_champion or (
        candidate_mae is not None and (current_mae is None or candidate_mae <= current_mae)
    )
    if should_promote:
        client.set_registered_model_alias(config.MLFLOW_MODEL_NAME, config.MLFLOW_MODEL_ALIAS, str(version))
    return should_promote


def log_run(result):
    setup()
    with mlflow.start_run(run_name=result["run_name"]) as run:
        mlflow.log_params(result["params"])
        mlflow.set_tags(result["tags"])
        numeric_metrics = {key: value for key, value in result["metrics"].items() if isinstance(value, (int, float))}
        mlflow.log_metrics(numeric_metrics)
        mlflow.log_dict(result["metrics"], "metrics.json")
        if result.get("feature_importance") is not None:
            mlflow.log_text(result["feature_importance"].to_csv(index=False), "feature_importance.csv")
        model_info = mlflow.sklearn.log_model(result["model"], artifact_path="model")
        registered = mlflow.register_model(model_info.model_uri, config.MLFLOW_MODEL_NAME)
        promoted = promote(registered.version, result["metrics"])
        return run.info.run_id, registered.version, promoted
