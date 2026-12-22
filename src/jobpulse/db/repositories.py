"""Persistence helpers for workflows, runs, tasks, and leases."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from jobpulse.db.models import TaskAttemptLog, TaskRun, WorkerLease, Workflow, WorkflowRun


class WorkflowRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, workflow: Workflow) -> Workflow:
        self.session.add(workflow)
        await self.session.flush()
        return workflow

    async def get(self, workflow_id: str) -> Workflow | None:
        return await self.session.get(Workflow, workflow_id)

    async def list_all(self) -> list[Workflow]:
        result = await self.session.execute(select(Workflow).order_by(Workflow.created_at.desc()))
        return list(result.scalars().all())

    async def delete(self, workflow: Workflow) -> None:
        await self.session.delete(workflow)

    async def due_cron_workflows(self, now: datetime) -> list[Workflow]:
        stmt = (
            select(Workflow)
            .where(Workflow.cron_expression.is_not(None))
            .where(Workflow.next_run_at.is_not(None))
            .where(Workflow.next_run_at <= now)
            .order_by(Workflow.next_run_at.asc())
        )
        result = await self.session.execute(stmt)
        return list(result.scalars().all())


class RunRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, run: WorkflowRun) -> WorkflowRun:
        self.session.add(run)
        await self.session.flush()
        return run

    async def get(self, run_id: str, *, with_tasks: bool = True) -> WorkflowRun | None:
        stmt = select(WorkflowRun).where(WorkflowRun.id == run_id)
        if with_tasks:
            stmt = stmt.options(selectinload(WorkflowRun.tasks).selectinload(TaskRun.attempts))
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_all(self, workflow_id: str | None = None) -> list[WorkflowRun]:
        stmt = select(WorkflowRun).options(selectinload(WorkflowRun.tasks))
        if workflow_id is not None:
            stmt = stmt.where(WorkflowRun.workflow_id == workflow_id)
        stmt = stmt.order_by(WorkflowRun.created_at.desc())
        result = await self.session.execute(stmt)
        return list(result.scalars().all())

    async def count_by_status(self) -> dict[str, int]:
        result = await self.session.execute(
            select(WorkflowRun.status, func.count()).group_by(WorkflowRun.status)
        )
        return {status: int(count) for status, count in result.all()}

    async def count(self) -> int:
        result = await self.session.execute(select(func.count()).select_from(WorkflowRun))
        return int(result.scalar_one())


class TaskRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, task: TaskRun) -> TaskRun:
        self.session.add(task)
        await self.session.flush()
        return task

    async def get(self, task_id: str) -> TaskRun | None:
        return await self.session.get(TaskRun, task_id)

    async def for_run(self, run_id: str) -> list[TaskRun]:
        result = await self.session.execute(
            select(TaskRun).where(TaskRun.run_id == run_id).order_by(TaskRun.created_at.asc())
        )
        return list(result.scalars().all())

    async def pending_for_active_runs(self) -> list[TaskRun]:
        result = await self.session.execute(
            select(TaskRun)
            .join(WorkflowRun, WorkflowRun.id == TaskRun.run_id)
            .where(WorkflowRun.status.in_(("Pending", "Running")))
            .where(TaskRun.status == "Pending")
            .order_by(TaskRun.created_at.asc())
        )
        return list(result.scalars().all())

    async def running(self) -> list[TaskRun]:
        result = await self.session.execute(select(TaskRun).where(TaskRun.status == "Running"))
        return list(result.scalars().all())

    async def expired_running(self, now: datetime) -> list[TaskRun]:
        result = await self.session.execute(
            select(TaskRun)
            .where(TaskRun.status == "Running")
            .where(TaskRun.lease_expires_at.is_not(None))
            .where(TaskRun.lease_expires_at <= now)
        )
        return list(result.scalars().all())

    async def count_running(self, workflow_id: str | None = None) -> int:
        stmt = select(func.count()).select_from(TaskRun).where(TaskRun.status == "Running")
        if workflow_id is not None:
            stmt = stmt.where(TaskRun.workflow_id == workflow_id)
        result = await self.session.execute(stmt)
        return int(result.scalar_one())

    async def count_by_status(self) -> dict[str, int]:
        result = await self.session.execute(
            select(TaskRun.status, func.count()).group_by(TaskRun.status)
        )
        return {status: int(count) for status, count in result.all()}


class AttemptLogRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, log: TaskAttemptLog) -> TaskAttemptLog:
        self.session.add(log)
        await self.session.flush()
        return log

    async def for_run(self, run_id: str) -> list[TaskAttemptLog]:
        result = await self.session.execute(
            select(TaskAttemptLog)
            .where(TaskAttemptLog.run_id == run_id)
            .order_by(TaskAttemptLog.started_at.asc(), TaskAttemptLog.attempt.asc())
        )
        return list(result.scalars().all())


class LeaseRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_for_task(self, task_run_id: str) -> WorkerLease | None:
        result = await self.session.execute(
            select(WorkerLease).where(WorkerLease.task_run_id == task_run_id)
        )
        return result.scalar_one_or_none()

    async def upsert(
        self,
        *,
        task_run_id: str,
        worker_id: str,
        now: datetime,
        expires_at: datetime,
    ) -> WorkerLease:
        lease = await self.get_for_task(task_run_id)
        if lease is None:
            lease = WorkerLease(
                task_run_id=task_run_id,
                worker_id=worker_id,
                acquired_at=now,
                heartbeat_at=now,
                lease_expires_at=expires_at,
            )
            self.session.add(lease)
        else:
            lease.worker_id = worker_id
            lease.heartbeat_at = now
            lease.lease_expires_at = expires_at
        await self.session.flush()
        return lease

    async def delete_for_task(self, task_run_id: str) -> None:
        lease = await self.get_for_task(task_run_id)
        if lease is not None:
            await self.session.delete(lease)

    async def expired(self, now: datetime) -> list[WorkerLease]:
        result = await self.session.execute(
            select(WorkerLease).where(WorkerLease.lease_expires_at <= now)
        )
        return list(result.scalars().all())

    async def count_expired(self, now: datetime) -> int:
        result = await self.session.execute(
            select(func.count())
            .select_from(WorkerLease)
            .where(WorkerLease.lease_expires_at <= now)
        )
        return int(result.scalar_one())


def task_to_spec_dict(task: TaskRun) -> dict[str, Any]:
    return {
        "task_key": task.task_key,
        "depends_on": list(task.depends_on),
        "status": task.status,
    }
