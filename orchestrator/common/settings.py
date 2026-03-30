"""
common/settings.py
Shared settings base class. Each service extends this with its own fields.
All configuration is read from environment variables (12-factor app).
"""
from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseAppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Postgres
    database_url: str = "postgresql://orchestrator:orchestrator@localhost:5432/orchestrator"

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # Logging
    log_level: str = "INFO"
    json_logs: bool = True

    # Kubernetes
    kube_namespace: str = "orchestrator"
    kube_in_cluster: bool = True        # True in production pods
    kube_config_path: str = "~/.kube/config"

    # Task runner image (default for tasks that don't specify one)
    task_runner_image: str = "orchestrator/task-runner:latest"

    # Metrics
    metrics_port: int = 9090


class APISettings(BaseAppSettings):
    host: str = "0.0.0.0"
    port: int = 8000
    workers: int = 4
    api_secret_key: str = "change-me-in-production"
    cors_origins: list[str] = ["*"]


class SchedulerSettings(BaseAppSettings):
    # How often the scheduler loop ticks (seconds)
    tick_interval_seconds: int = 10

    # Distributed lock TTL (seconds) — prevents split-brain on multi-instance
    leader_lock_ttl_seconds: int = 30
    leader_lock_key: str = "orchestrator:scheduler:leader"


class WorkerSettings(BaseAppSettings):
    # How many tasks this worker processes concurrently
    concurrency: int = 10

    # How often the worker polls for completed K8s jobs (seconds)
    job_poll_interval_seconds: int = 5

    # Max time to wait for a K8s job to be scheduled before giving up
    job_schedule_timeout_seconds: int = 120

    # S3/GCS bucket for task logs (set empty to use k8s pod logs only)
    log_bucket: str = ""