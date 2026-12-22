"""Pydantic request and response models."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class TaskDefinition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_key: str = Field(min_length=1, max_length=120)
    handler: str = Field(min_length=1, max_length=80)
    params: dict[str, Any] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)
    max_retries: int = Field(default=0, ge=0, le=20)
    backoff_seconds: float = Field(default=1.0, ge=0)

    @field_validator("depends_on")
    @classmethod
    def unique_dependencies(cls, value: list[str]) -> list[str]:
        if len(value) != len(set(value)):
            raise ValueError("depends_on must not contain duplicate keys")
        return value


class WorkflowCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)
    cron_expression: str | None = None
    max_concurrency: int = Field(default=4, ge=1, le=100)
    tasks: list[TaskDefinition] = Field(min_length=1)


class TaskRunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    task_key: str
    handler: str
    status: str
    depends_on: list[str]
    attempt_count: int
    max_retries: int
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    worker_id: str | None = None
    lease_expires_at: datetime | None = None


class WorkflowOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    cron_expression: str | None
    max_concurrency: int
    tasks: list[dict[str, Any]]
    next_run_at: datetime | None
    created_at: datetime
    updated_at: datetime


class WorkflowRunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    run_id: str
    workflow_id: str
    status: str
    trigger: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    tasks: list[TaskRunOut]


class TriggerResponse(BaseModel):
    run_id: str
    status: str
    tasks: list[TaskRunOut]


class AttemptLogOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    task_key: str
    attempt: int
    status: str
    worker_id: str | None
    started_at: datetime
    finished_at: datetime | None
    error: str | None
    detail: dict[str, Any] | None


class RunLogsOut(BaseModel):
    run_id: str
    logs: list[AttemptLogOut]


class TickResponse(BaseModel):
    cron_fired: int
    leases_reclaimed: int


class HealthResponse(BaseModel):
    status: str
    database: str
    worker_id: str


class MetricsResponse(BaseModel):
    workflows_total: int
    runs_total: int
    runs_by_status: dict[str, int]
    tasks_by_status: dict[str, int]
    tasks_running: int
    leases_expired: int
    scheduler_ticks: int
    leases_reclaimed_total: int
    cron_fired_total: int
