from __future__ import annotations

import ast
import io
import json
import os
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import requests
import streamlit as st

SERVING_API_URL = os.getenv("SERVING_API_URL", "http://127.0.0.1:8001").rstrip("/")
SERVING_API_TOKEN = os.getenv("API_VIEWER_TOKEN", "") or os.getenv("API_OPERATOR_TOKEN", "")
MLFLOW_URL = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000").rstrip("/")
MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "demand_hourly_forecaster")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion_hourly_histgb")
MLFLOW_EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "demand_forecasting")
TIMEOUT = 10

KNOWN_ALIASES = {
    "demand_hourly_forecaster": ["champion_hourly_histgb"],
    "demand_forecaster": ["champion"],
    "demand_daily_forecaster": ["champion_daily"],
    "demand_weekly_forecaster": ["champion_weekly"],
}


def is_error(payload: Any) -> bool:
    return isinstance(payload, dict) and "_error" in payload


def _get(url: str, path: str, params: dict | None = None) -> Any:
    try:
        headers = {}
        if url == SERVING_API_URL and SERVING_API_TOKEN and SERVING_API_TOKEN != "change-me":
            headers["Authorization"] = f"Bearer {SERVING_API_TOKEN}"
        resp = requests.get(f"{url}{path}", params=params or {}, headers=headers, timeout=TIMEOUT)
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:  # noqa: BLE001
        return {"_error": str(exc)}


@st.cache_data(ttl=30, show_spinner=False)
def api_get(path: str, params: dict | None = None) -> Any:
    return _get(SERVING_API_URL, path, params)


def api_get_now(path: str, params: dict | None = None) -> Any:
    return _get(SERVING_API_URL, path, params)


@st.cache_data(ttl=60, show_spinner=False)
def mlflow_get(path: str, params: dict | None = None) -> Any:
    return _get(MLFLOW_URL, path, params)


@st.cache_data(ttl=60, show_spinner=False)
def mlflow_post(path: str, body: dict) -> Any:
    try:
        resp = requests.post(f"{MLFLOW_URL}{path}", json=body, timeout=TIMEOUT)
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:  # noqa: BLE001
        return {"_error": str(exc)}


def service_health() -> dict:
    api = api_get("/health")
    api_ok = not is_error(api)
    mlflow_ok = False
    mlflow_error = None
    try:
        resp = requests.get(f"{MLFLOW_URL}/health", timeout=TIMEOUT)
        mlflow_ok = resp.ok
        if not resp.ok:
            mlflow_error = f"HTTP {resp.status_code}"
    except Exception as exc:  # noqa: BLE001
        mlflow_error = str(exc)
    return {
        "api_ok": api_ok,
        "db_ok": bool((api or {}).get("db_ok")) if api_ok else False,
        "mlflow_ok": mlflow_ok,
        "api_error": (api or {}).get("_error") if is_error(api) else None,
        "mlflow_error": mlflow_error,
    }


def _kv(pairs) -> dict:
    return {item["key"]: item["value"] for item in (pairs or [])}


def _num(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _metric(metrics: dict, *names: str) -> float | None:
    for name in names:
        value = _num(metrics.get(name))
        if value is not None:
            return value
    return None


def _features(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    if not isinstance(raw, str) or not raw.strip():
        return []
    text = raw.strip()
    for loader in (json.loads, ast.literal_eval):
        try:
            value = loader(text)
            if isinstance(value, list):
                return [str(item) for item in value]
        except (ValueError, SyntaxError):
            continue
    cleaned = text.strip("[]").replace("'", "").replace('"', "")
    return [item.strip() for item in cleaned.split(",") if item.strip()]


def _run_details(run_id: str) -> dict:
    payload = mlflow_get("/api/2.0/mlflow/runs/get", {"run_id": run_id})
    if is_error(payload):
        return {}
    run = (payload or {}).get("run", {})
    info = run.get("info", {})
    data = run.get("data", {})
    metrics = _kv(data.get("metrics"))
    params = _kv(data.get("params"))
    tags = _kv(data.get("tags"))
    start_ms = info.get("start_time")
    created = None
    if start_ms:
        created = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
    return {
        "run_name": info.get("run_name", ""),
        "status": info.get("status", ""),
        "start_time": created,
        "metrics": metrics,
        "params": params,
        "tags": tags,
        "feature_list": _features(tags.get("feature_list") or params.get("feature_list")),
        "target_mode": params.get("target_mode") or tags.get("target_mode") or "level",
    }


def _run_row(run: dict, experiment_name: str = "") -> dict:
    info = run.get("info", {})
    data = run.get("data", {})
    metrics = _kv(data.get("metrics"))
    tags = _kv(data.get("tags"))
    params = _kv(data.get("params"))
    start_ms = info.get("start_time")
    created = None
    if start_ms:
        created = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc)
    row = {
        "run_id": info.get("run_id", ""),
        "run_id_short": (info.get("run_id") or "")[:8],
        "run_name": info.get("run_name", ""),
        "experiment": experiment_name,
        "status": info.get("status", ""),
        "start_time": created,
        "target_mode": params.get("target_mode") or tags.get("target_mode") or "",
    }
    for key, value in metrics.items():
        row[f"m_{key}"] = _num(value)
    return row


@st.cache_data(ttl=60, show_spinner=False)
def load_mlflow_data() -> dict:
    result: dict[str, Any] = {
        "error": None,
        "registry_error": None,
        "runs_error": None,
        "models": [],
        "models_df": pd.DataFrame(),
        "champion": None,
        "champion_metrics": {},
        "champion_params": {},
        "champion_tags": {},
        "champion_features": [],
        "runs": pd.DataFrame(),
        "experiments": [],
        "feature_importance": pd.DataFrame(),
    }

    registered = mlflow_get(
        "/api/2.0/mlflow/registered-models/search",
        {"max_results": 100},
    )
    if is_error(registered):
        result["error"] = f"Registry MLflow tidak tersedia: {registered['_error']}"
        result["registry_error"] = registered["_error"]
        return result

    rows: list[dict[str, Any]] = []
    for model in (registered or {}).get("registered_models", []):
        name = model.get("name")
        if not name:
            continue
        versions_payload = mlflow_get(
            "/api/2.0/mlflow/model-versions/search",
            {"filter": f"name='{name}'", "max_results": 100},
        )
        if is_error(versions_payload):
            continue
        alias_map: dict[str, list[str]] = {}
        for alias in KNOWN_ALIASES.get(name, []):
            alias_payload = mlflow_get(
                "/api/2.0/mlflow/registered-models/alias",
                {"name": name, "alias": alias},
            )
            if not is_error(alias_payload):
                version = str(((alias_payload or {}).get("model_version") or {}).get("version") or "")
                if version:
                    alias_map.setdefault(version, []).append(alias)
        for version in (versions_payload or {}).get("model_versions", []):
            version_number = str(version.get("version"))
            run_id = version.get("run_id")
            details = _run_details(run_id) if run_id else {}
            metrics = details.get("metrics", {})
            params = details.get("params", {})
            tags = details.get("tags", {})
            aliases = set(version.get("aliases") or [])
            aliases.update(alias_map.get(version_number, []))
            row = {
                "name": name,
                "version": version_number,
                "aliases": sorted(aliases),
                "aliases_label": ", ".join(sorted(aliases)),
                "run_id": run_id or "",
                "run_id_short": (run_id or "")[:8],
                "run_name": details.get("run_name", ""),
                "status": details.get("status", version.get("status", "")),
                "created_at": details.get("start_time"),
                "mae": _metric(metrics, "mae", "hourly_mae"),
                "rmse": _metric(metrics, "rmse", "hourly_rmse"),
                "mape": _metric(metrics, "mape", "hourly_mape"),
                "smape": _metric(metrics, "smape", "hourly_smape"),
                "baseline_mae": _metric(metrics, "baseline_mae", "hourly_baseline_mae"),
                "baseline_mape": _metric(metrics, "baseline_mape", "hourly_baseline_mape"),
                "persistence_mae": _metric(metrics, "persistence_mae", "hourly_persistence_mae"),
                "persistence_mape": _metric(metrics, "persistence_mape", "hourly_persistence_mape"),
                "model": params.get("model", tags.get("model", "")),
                "target_mode": details.get("target_mode", ""),
                "feature_list": details.get("feature_list", []),
                "metrics": metrics,
                "params": params,
                "tags": tags,
            }
            rows.append(row)
            if name == MODEL_NAME and MODEL_ALIAS in aliases:
                result["champion"] = row
                result["champion_metrics"] = metrics
                result["champion_params"] = params
                result["champion_tags"] = tags
                result["champion_features"] = row.get("feature_list", [])
                try:
                    artifact = requests.get(
                        f"{MLFLOW_URL}/get-artifact",
                        params={"run_id": run_id, "path": "feature_importance.csv"},
                        timeout=3,
                    )
                    if artifact.ok and artifact.text and "feature" in artifact.text.lower():
                        fi = pd.read_csv(io.StringIO(artifact.text))
                        if not fi.empty and len(fi.columns) >= 2:
                            result["feature_importance"] = fi
                except Exception:  # noqa: BLE001
                    pass

    result["models"] = rows
    result["models_df"] = pd.DataFrame(rows)

    experiments_payload = mlflow_get(
        "/api/2.0/mlflow/experiments/search",
        {"max_results": 100},
    )
    experiments = (experiments_payload or {}).get("experiments", []) if not is_error(experiments_payload) else []
    result["experiments"] = experiments
    exp_names = {str(exp.get("experiment_id")): exp.get("name", "") for exp in experiments}
    exp_ids = [str(exp.get("experiment_id")) for exp in experiments if exp.get("experiment_id")]

    if not exp_ids:
        result["runs_error"] = "Tidak ada experiment MLflow."
        return result

    search = mlflow_post(
        "/api/2.0/mlflow/runs/search",
        {
            "experiment_ids": exp_ids,
            "max_results": 500,
            "order_by": ["attributes.start_time DESC"],
        },
    )
    if is_error(search):
        result["runs_error"] = search["_error"]
        return result

    run_rows = []
    for run in (search or {}).get("runs", []):
        exp_id = str((run.get("info") or {}).get("experiment_id", ""))
        run_rows.append(_run_row(run, exp_names.get(exp_id, exp_id)))
    result["runs"] = pd.DataFrame(run_rows)
    return result
