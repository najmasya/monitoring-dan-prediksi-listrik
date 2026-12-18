import time

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.responses import Response


JOB_RUNS = Counter(
    "pipeline_job_runs_total",
    "Trainer pipeline job executions.",
    ("operation", "status"),
)
JOB_DURATION = Histogram(
    "pipeline_job_duration_seconds",
    "Trainer pipeline job execution duration in seconds.",
    ("operation",),
)
JOB_LAST_SUCCESS = Gauge(
    "pipeline_job_last_success_timestamp_seconds",
    "Unix timestamp of the last successful trainer pipeline job.",
    ("operation",),
)
ML_PROMOTIONS = Counter(
    "ml_promotion_total",
    "Model promotion decisions produced by training jobs.",
    ("horizon", "decision"),
)
ML_CANDIDATE_FAILURES = Counter(
    "ml_candidate_failures_total",
    "Candidate model failures produced by training jobs.",
    ("horizon",),
)


def _record_training_outputs(result):
    if not isinstance(result, dict):
        return

    horizon = result.get("horizon")
    if horizon and "promoted_to_champion" in result:
        decision = "promoted" if result["promoted_to_champion"] else "kept_champion"
        ML_PROMOTIONS.labels(horizon=horizon, decision=decision).inc()
        failures = sum(
            candidate.get("status") == "error"
            for candidate in result.get("candidates", [])
            if isinstance(candidate, dict)
        )
        if failures:
            ML_CANDIDATE_FAILURES.labels(horizon=horizon).inc(failures)

    for value in result.values():
        if isinstance(value, dict):
            _record_training_outputs(value)


def run_job(job, operation, *, records_training_output=False):
    started = time.perf_counter()
    try:
        result = operation()
    except Exception:
        JOB_RUNS.labels(operation=job, status="failure").inc()
        raise
    else:
        JOB_RUNS.labels(operation=job, status="success").inc()
        JOB_LAST_SUCCESS.labels(operation=job).set_to_current_time()
        if records_training_output:
            _record_training_outputs(result)
        return result
    finally:
        JOB_DURATION.labels(operation=job).observe(time.perf_counter() - started)


def metrics_response():
    return Response(
        content=generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST}
    )
