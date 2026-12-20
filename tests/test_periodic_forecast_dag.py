import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest


class Node:
    def __init__(self, task_id, function, options):
        self.task_id = task_id
        self.function = function
        self.options = options
        self.downstream = []

    def __rshift__(self, other):
        self.downstream.append(other.task_id)
        return other


@pytest.fixture
def dag_module(monkeypatch):
    nodes = []

    def task_decorator(function=None, **options):
        def decorate(func):
            def invoke(*args, **kwargs):
                node = Node(options.get("task_id", func.__name__), func, options)
                nodes.append(node)
                return node

            return invoke

        return decorate(function) if function else decorate

    task_decorator.short_circuit = task_decorator

    def dag_decorator(**options):
        def decorate(func):
            def invoke():
                nodes.clear()
                func()
                return SimpleNamespace(options=options, tasks=list(nodes))

            return invoke

        return decorate

    airflow = ModuleType("airflow")
    decorators = ModuleType("airflow.decorators")
    decorators.dag = dag_decorator
    decorators.task = task_decorator
    models = ModuleType("airflow.models")
    models.Variable = SimpleNamespace(get=lambda key: pytest.fail(f"unexpected Variable.get({key})"))
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.decorators", decorators)
    monkeypatch.setitem(sys.modules, "airflow.models", models)

    alert = ModuleType("utils.alert")
    alert.on_failure_callback = object()
    writer = ModuleType("utils.postgres_writer")
    writer.publish_periodic_forecasts_to_postgres = lambda: {"status": "published"}
    monkeypatch.setitem(sys.modules, "utils.alert", alert)
    monkeypatch.setitem(sys.modules, "utils.postgres_writer", writer)

    path = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "periodic_forecast_pipeline.py"
    spec = importlib.util.spec_from_file_location("periodic_forecast_pipeline_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_dag_schedule_timezone_defaults_and_dependencies(dag_module):
    dag = dag_module.periodic_forecast_pipeline_dag
    assert dag.options["schedule"] == "30 0 * * *"
    assert dag.options["start_date"].tzinfo.key == "Asia/Jakarta"
    assert dag.options["catchup"] is False
    assert dag.options["max_active_runs"] == 1
    assert dag.options["default_args"]["retries"] == 2
    assert dag.options["default_args"]["execution_timeout"].total_seconds() == 20 * 60
    assert dag.options["default_args"]["on_failure_callback"] is dag_module.on_failure_callback

    tasks = {task.task_id: task for task in dag.tasks}
    assert list(tasks) == [
        "generate_daily_forecast",
        "weekly_boundary",
        "generate_weekly_forecast",
        "publish_periodic_forecasts",
    ]
    assert tasks["generate_daily_forecast"].downstream == ["weekly_boundary", "publish_periodic_forecasts"]
    assert tasks["weekly_boundary"].downstream == ["generate_weekly_forecast"]
    assert tasks["generate_weekly_forecast"].downstream == ["publish_periodic_forecasts"]
    assert tasks["publish_periodic_forecasts"].downstream == []
    assert tasks["weekly_boundary"].options["ignore_downstream_trigger_rules"] is False
    assert tasks["publish_periodic_forecasts"].options["trigger_rule"] == "none_failed_min_one_success"


def test_weekly_branch_uses_monday_boundary_in_wib(dag_module):
    monday = datetime(2026, 12, 20, 17, 30, tzinfo=timezone.utc)
    tuesday = datetime(2026, 12, 21, 17, 30, tzinfo=timezone.utc)
    assert dag_module._is_monday_boundary(monday)
    assert not dag_module._is_monday_boundary(tuesday)


def test_forecast_call_uses_runtime_token_and_returns_small_summary(dag_module, monkeypatch):
    calls = []
    monkeypatch.delenv("JOB_RUNNER_TOKEN", raising=False)

    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {
                "status": "success",
                "count": 3,
                "target_date": "2026-12-19T00:00:00",
                "predictions": ["large-payload"],
            }

    monkeypatch.setattr(dag_module.Variable, "get", lambda key: "runtime-secret")
    monkeypatch.setattr(
        dag_module.requests,
        "post",
        lambda url, headers, timeout: calls.append((url, headers, timeout)) or Response(),
    )

    result = dag_module._call_forecast("daily-forecast")
    assert result == {
        "status": "success",
        "count": 3,
        "target_date": "2026-12-19T00:00:00",
    }
    assert calls == [
        (
            f"{dag_module.TRAINER_URL}/daily-forecast",
            {"X-Token": "runtime-secret"},
            dag_module.REQUEST_TIMEOUT,
        )
    ]


def test_forecast_call_rejects_skipped_artifact(dag_module, monkeypatch):
    response = SimpleNamespace(
        raise_for_status=lambda: None,
        json=lambda: {"status": "skipped", "count": 0},
    )
    monkeypatch.setattr(dag_module.Variable, "get", lambda key: "runtime-secret")
    monkeypatch.setattr(dag_module.requests, "post", lambda *args, **kwargs: response)

    with pytest.raises(RuntimeError, match="did not produce"):
        dag_module._call_forecast("weekly-forecast")
