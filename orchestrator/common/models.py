"""
common/models.py
Shared Pydantic models and enums used across all services.
These are the canonical data contracts for the entire platform.
"""
from __future__ import annotations

import enum
from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID

from pydantic import BaseModel, Field


# Enumerations

class PipelineStatus(str, enum.Enum):
    ACTIVE = "active"
    PAUSED = "paused"
    ARCHIVED = "archived"


class RunStatus(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"


class TaskStatus(str, enum.Enum):
    PENDING = "pending"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    RETRYING = "retrying"
    SKIPPED = "skipped"
    UPSTREAM_FAILED = "upstream_failed"


class TriggerType(str, enum.Enum):
    SCHEDULED = "scheduled"
    MANUAL = "manual"
    BACKFILL = "backfill"


# Pipeline SDK export models (serialized pipeline definition)

class TaskDefinition(BaseModel):
    """Serialized representation of a Task node in the DAG."""
    name: str
    image: str = "orchestrator/task-runner:latest"
    command: List[str] = Field(default_factory=list)
    env: Dict[str, str] = Field(default_factory=dict)
    retries: int = 0
    retry_delay_seconds: int = 30
    timeout_seconds: Optional[int] = None
    depends_on: List[str] = Field(default_factory=list)  # task names
    resources: ResourceRequirements = Field(default_factory=lambda: ResourceRequirements())


class ResourceRequirements(BaseModel):
    cpu_request: str = "100m"
    cpu_limit: str = "500m"
    memory_request: str = "128Mi"
    memory_limit: str = "512Mi"


class PipelineDefinition(BaseModel):
    """Full serialized pipeline definition stored in the metadata DB."""
    name: str
    description: str = ""
    schedule: Optional[str] = None          # cron expression or None
    tasks: List[TaskDefinition] = Field(default_factory=list)
    default_args: Dict[str, Any] = Field(default_factory=dict)
    tags: List[str] = Field(default_factory=list)
    version: int = 1


# Database row models (read from PostgreSQL)

class PipelineRow(BaseModel):
    id: UUID
    name: str
    description: str
    schedule: Optional[str]
    definition: PipelineDefinition
    status: PipelineStatus
    version: int
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class PipelineRunRow(BaseModel):
    id: UUID
    pipeline_id: UUID
    pipeline_name: str
    status: RunStatus
    trigger_type: TriggerType
    logical_date: datetime          # the "data interval" date
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    created_at: datetime
    run_config: Dict[str, Any] = Field(default_factory=dict)

    class Config:
        from_attributes = True


class TaskRunRow(BaseModel):
    id: UUID
    pipeline_run_id: UUID
    task_name: str
    status: TaskStatus
    attempt: int
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    log_url: Optional[str]
    kubernetes_job_name: Optional[str]
    error_message: Optional[str]
    created_at: datetime

    class Config:
        from_attributes = True


# Queue message models (serialized into Redis)

class TaskMessage(BaseModel):
    """Message placed on the Redis task queue by the scheduler."""
    task_run_id: UUID
    pipeline_run_id: UUID
    pipeline_name: str
    task_name: str
    attempt: int
    task_definition: TaskDefinition
    logical_date: datetime
    run_config: Dict[str, Any] = Field(default_factory=dict)


# API request/response models

class RegisterPipelineRequest(BaseModel):
    definition: PipelineDefinition


class TriggerRunRequest(BaseModel):
    pipeline_name: str
    logical_date: Optional[datetime] = None
    run_config: Dict[str, Any] = Field(default_factory=dict)
    trigger_type: TriggerType = TriggerType.MANUAL


class BackfillRequest(BaseModel):
    pipeline_name: str
    start_date: datetime
    end_date: datetime
    run_config: Dict[str, Any] = Field(default_factory=dict)


class PipelineResponse(BaseModel):
    id: UUID
    name: str
    description: str
    schedule: Optional[str]
    status: PipelineStatus
    version: int
    created_at: datetime


class RunResponse(BaseModel):
    id: UUID
    pipeline_name: str
    status: RunStatus
    trigger_type: TriggerType
    logical_date: datetime
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    created_at: datetime
    task_runs: List[TaskRunRow] = Field(default_factory=list)


class PaginatedResponse(BaseModel):
    items: List[Any]
    total: int
    page: int
    page_size: int