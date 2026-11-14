"""Endpoint /metrics Prometheus untuk worker non-HTTP."""
import os

from prometheus_client import start_http_server


def start_metrics_server(port: int | None = None) -> None:
    start_http_server(int(port or os.getenv("METRICS_PORT", "8000")))
