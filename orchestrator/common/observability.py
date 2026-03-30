"""
common/observability.py
Structured JSON logging + Prometheus metrics for all services.

Every service imports configure_logging() and the metric objects from here,
ensuring consistent label schemas across the platform.
"""
from __future__ import annotations

import logging
import sys
from typing import Optional

import structlog
from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    CollectorRegistry,
    REGISTRY,
    start_http_server,
)

# ---------------------------------------------------------------------------
# Structured logging
# ---------------------------------------------------------------------------

def configure_logging(
    service_name: str,
    log_level: str = "INFO",
    json_logs: bool = True,
) -> None:
    """
    Configure structlog for the given service.
    In production (json_logs=True) outputs newline-delimited JSON.
    In development outputs pretty console output.
    """
    log_level_int = getattr(logging, log_level.upper(), logging.INFO)

    shared_processors = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    if json_logs:
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=True)

    structlog.configure(
        processors=shared_processors + [renderer],
        wrapper_class=structlog.make_filtering_bound_logger(log_level_int),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )

    # Also configure stdlib logging to route through structlog
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=log_level_int,
    )

    # Bind service name to all log entries
    structlog.contextvars.bind_contextvars(service=service_name)


def get_logger(name: str) -> structlog.BoundLogger:
    return structlog.get_logger(name)


# ---------------------------------------------------------------------------
# Prometheus metrics (module-level singletons)
# ---------------------------------------------------------------------------

# --- Pipeline run metrics ---
PIPELINE_RUNS_TOTAL = Counter(
    "orchestrator_pipeline_runs_total",
    "Total number of pipeline runs by status",
    ["pipeline_name", "status", "trigger_type"],
)

PIPELINE_RUN_DURATION_SECONDS = Histogram(
    "orchestrator_pipeline_run_duration_seconds",
    "Pipeline run duration in seconds",
    ["pipeline_name"],
    buckets=[30, 60, 120, 300, 600, 1800, 3600],
)

# --- Task metrics ---
TASK_RUNS_TOTAL = Counter(
    "orchestrator_task_runs_total",
    "Total number of task runs by status",
    ["pipeline_name", "task_name", "status"],
)

TASK_RUN_DURATION_SECONDS = Histogram(
    "orchestrator_task_run_duration_seconds",
    "Task run duration in seconds",
    ["pipeline_name", "task_name"],
    buckets=[5, 10, 30, 60, 120, 300, 600],
)

TASK_RETRIES_TOTAL = Counter(
    "orchestrator_task_retries_total",
    "Total number of task retry attempts",
    ["pipeline_name", "task_name"],
)

# --- Queue metrics ---
QUEUE_DEPTH = Gauge(
    "orchestrator_queue_depth",
    "Current number of tasks in the Redis queue",
)

INFLIGHT_TASKS = Gauge(
    "orchestrator_inflight_tasks",
    "Number of tasks currently running as Kubernetes Jobs",
)

# --- Scheduler metrics ---
SCHEDULER_TICKS_TOTAL = Counter(
    "orchestrator_scheduler_ticks_total",
    "Number of scheduler evaluation cycles completed",
)

SCHEDULER_ERRORS_TOTAL = Counter(
    "orchestrator_scheduler_errors_total",
    "Number of errors encountered during scheduling",
    ["error_type"],
)

# --- Worker metrics ---
WORKER_JOBS_LAUNCHED_TOTAL = Counter(
    "orchestrator_worker_jobs_launched_total",
    "Total Kubernetes jobs launched by workers",
    ["pipeline_name", "task_name"],
)

WORKER_ERRORS_TOTAL = Counter(
    "orchestrator_worker_errors_total",
    "Worker errors by type",
    ["error_type"],
)


def start_metrics_server(port: int = 9090) -> None:
    """Start the Prometheus metrics HTTP server on the given port."""
    start_http_server(port)
    logging.getLogger(__name__).info("Prometheus metrics server started on port %d", port)