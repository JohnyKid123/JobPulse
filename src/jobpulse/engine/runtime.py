"""Lease-based worker runtime, cron scheduler, and crash-recovery sweeper."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from jobpulse.config import Settings
from jobpulse.db.models import TaskAttemptLog, TaskRun, Workflow, WorkflowRun, new_id
from jobpulse.db.repositories import (
    AttemptLogRepository,
    LeaseRepository,
    RunRepository,
    TaskRepository,
    WorkflowRepository,
)
from jobpulse.domain.clock import Clock, SystemClock
from jobpulse.domain.cron import CronExpression
from jobpulse.domain.dag import TaskSpec, ready_task_keys, skip_keys_after_failure
from jobpulse.domain.retry import compute_backoff
from jobpulse.engine.handlers import HandlerRegistry, TaskContext, default_registry

logger = logging.getLogger(__name__)

RUN_TERMINAL = frozenset({"Succeeded", "Failed", "Canceled"})
TASK_TERMINAL = frozenset({"Succeeded", "Failed", "Skipped", "Canceled"})


def task_specs(workflow: Workflow) -> list[TaskSpec]:
    return [
        TaskSpec(task_key=item["task_key"], depends_on=tuple(item.get("depends_on") or []))
        for item in workflow.tasks
    ]


class Runtime:
    """Coordinates scheduling, claiming, execution, retries, and recovery."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        clock: Clock | None = None,
        registry: HandlerRegistry | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.settings = settings
        self.session_factory = session_factory
        self.clock = clock or SystemClock()
        self.registry = registry or default_registry()
        self.rng = rng or random.Random()
        self._loop_task: asyncio.Task[None] | None = None
        self._stopped = asyncio.Event()
        self._drain_lock = asyncio.Lock()
        self.metrics_ticks = 0
        self.metrics_reclaimed = 0
        self.metrics_cron_fired = 0

    def now(self) -> datetime:
        return self.clock.now()

    async def start(self) -> None:
        if not self.settings.enable_background_loops:
            return
        self._stopped.clear()
        self._loop_task = asyncio.create_task(self._run_loop(), name="jobpulse-runtime")

    async def stop(self) -> None:
        self._stopped.set()
        if self._loop_task is not None:
            self._loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._loop_task
            self._loop_task = None

    async def _run_loop(self) -> None:
        while not self._stopped.is_set():
            try:
                await self.tick()
                await self.process_ready()
            except Exception:
                logger.exception("Runtime loop iteration failed")
            try:
                await asyncio.wait_for(
                    self._stopped.wait(),
                    timeout=self.settings.poll_interval_seconds,
                )
            except TimeoutError:
                continue

    async def tick(self) -> dict[str, int]:
        """Evaluate due cron schedules and reclaim expired worker leases."""

        self.metrics_ticks += 1
        fired = await self._fire_due_cron()
        reclaimed = await self.reclaim_expired_leases()
        await self._refresh_active_runs()
        return {"cron_fired": fired, "leases_reclaimed": reclaimed}

    async def drain(self, *, max_steps: int = 200) -> None:
        """Process ready work until the system is idle or retries are waiting."""

        async with self._drain_lock:
            for _ in range(max_steps):
                await self.tick()
                progressed = await self.process_ready()
                waiting = await self._has_future_retries()
                active = await self._has_active_runs()
                if not progressed and not waiting and not active:
                    return
                if not progressed and waiting:
                    await self._advance_waiting_retries()
                    continue
                if not progressed and active:
                    # Tasks may be running in this process only during process_ready.
                    return
            raise TimeoutError("Runtime drain exceeded max_steps")

    async def process_ready(self) -> bool:
        claimed = await self.claim_ready_tasks()
        if not claimed:
            return False
        await asyncio.gather(*(self._execute_claimed(task_id) for task_id in claimed))
        await self._refresh_active_runs()
        return True

    async def claim_ready_tasks(self, *, limit: int | None = None) -> list[str]:
        now = self.now()
        claimed: list[str] = []
        async with self.session_factory() as session:
            tasks_repo = TaskRepository(session)
            workflows = WorkflowRepository(session)
            running_global = await tasks_repo.count_running()
            capacity = self.settings.max_concurrent_tasks - running_global
            if limit is not None:
                capacity = min(capacity, limit)
            if capacity <= 0:
                return []

            pending = await tasks_repo.pending_for_active_runs()
            by_run: dict[str, list[TaskRun]] = {}
            for task in pending:
                by_run.setdefault(task.run_id, []).append(task)

            runs_repo = RunRepository(session)
            for run_id in by_run:
                if capacity <= 0:
                    break
                run = await runs_repo.get(run_id)
                if run is None or run.status in RUN_TERMINAL or run.cancel_requested:
                    continue
                workflow = await workflows.get(run.workflow_id)
                if workflow is None:
                    continue
                statuses = {task.task_key: task.status for task in run.tasks}
                ready_keys = ready_task_keys(task_specs(workflow), statuses)
                running_wf = await tasks_repo.count_running(workflow.id)
                wf_capacity = max(workflow.max_concurrency - running_wf, 0)
                for task in run.tasks:
                    if capacity <= 0 or wf_capacity <= 0:
                        break
                    if task.task_key not in ready_keys:
                        continue
                    if task.next_attempt_at is not None and _aware(task.next_attempt_at) > now:
                        continue
                    if await self._claim_task(session, task, now):
                        claimed.append(task.id)
                        capacity -= 1
                        wf_capacity -= 1
            await session.commit()
        return claimed

    async def reclaim_expired_leases(self) -> int:
        now = self.now()
        reclaimed = 0
        async with self.session_factory() as session:
            tasks_repo = TaskRepository(session)
            leases = LeaseRepository(session)
            expired_tasks = await tasks_repo.expired_running(now)
            expired_leases = await leases.expired(now)
            expired_ids = {task.id for task in expired_tasks}
            for lease in expired_leases:
                expired_ids.add(lease.task_run_id)
            for task_id in expired_ids:
                task = await tasks_repo.get(task_id)
                if task is None or task.status != "Running":
                    await leases.delete_for_task(task_id)
                    continue
                task.status = "Pending"
                task.worker_id = None
                task.lease_expires_at = None
                task.error = "Lease expired; task requeued by crash-recovery sweeper"
                await leases.delete_for_task(task.id)
                session.add(
                    TaskAttemptLog(
                        id=new_id(),
                        task_run_id=task.id,
                        run_id=task.run_id,
                        task_key=task.task_key,
                        attempt=task.attempt_count,
                        status="Reclaimed",
                        worker_id=None,
                        started_at=now,
                        finished_at=now,
                        error="Worker lease expired",
                        detail={"reason": "lease_expired"},
                    )
                )
                reclaimed += 1
            await session.commit()
        self.metrics_reclaimed += reclaimed
        return reclaimed

    async def create_run(
        self,
        session: AsyncSession,
        workflow: Workflow,
        *,
        trigger: str,
    ) -> WorkflowRun:
        now = self.now()
        run = WorkflowRun(
            id=new_id(),
            workflow_id=workflow.id,
            status="Pending",
            trigger=trigger,
            cancel_requested=False,
            created_at=now,
        )
        session.add(run)
        await session.flush()
        for item in workflow.tasks:
            session.add(
                TaskRun(
                    id=new_id(),
                    run_id=run.id,
                    workflow_id=workflow.id,
                    task_key=item["task_key"],
                    handler=item["handler"],
                    params=dict(item.get("params") or {}),
                    depends_on=list(item.get("depends_on") or []),
                    status="Pending",
                    max_retries=int(item.get("max_retries") or 0),
                    backoff_seconds=float(item.get("backoff_seconds") or 0),
                    attempt_count=0,
                    created_at=now,
                )
            )
        await session.flush()
        return run

    async def cancel_run(self, run_id: str) -> WorkflowRun | None:
        now = self.now()
        async with self.session_factory() as session:
            runs = RunRepository(session)
            run = await runs.get(run_id)
            if run is None:
                return None
            if run.status in RUN_TERMINAL:
                return run
            run.cancel_requested = True
            run.status = "Canceled"
            run.finished_at = now
            leases = LeaseRepository(session)
            for task in run.tasks:
                if task.status in TASK_TERMINAL:
                    continue
                if task.status == "Running":
                    task.status = "Canceled"
                    task.finished_at = now
                    task.lease_expires_at = None
                    task.worker_id = None
                    await leases.delete_for_task(task.id)
                else:
                    task.status = "Canceled"
                    task.finished_at = now
            await session.commit()
            await session.refresh(run)
            return await runs.get(run_id)

    async def _claim_task(self, session: AsyncSession, task: TaskRun, now: datetime) -> bool:
        if task.status != "Pending":
            return False
        expires = now + timedelta(seconds=self.settings.lease_seconds)
        task.status = "Running"
        task.worker_id = self.settings.worker_id
        task.lease_expires_at = expires
        task.attempt_count += 1
        if task.started_at is None:
            task.started_at = now
        run = await session.get(WorkflowRun, task.run_id)
        if run is not None and run.status == "Pending":
            run.status = "Running"
            run.started_at = run.started_at or now
        leases = LeaseRepository(session)
        await leases.upsert(
            task_run_id=task.id,
            worker_id=self.settings.worker_id,
            now=now,
            expires_at=expires,
        )
        session.add(
            TaskAttemptLog(
                id=new_id(),
                task_run_id=task.id,
                run_id=task.run_id,
                task_key=task.task_key,
                attempt=task.attempt_count,
                status="Running",
                worker_id=self.settings.worker_id,
                started_at=now,
            )
        )
        await session.flush()
        return True

    async def _execute_claimed(self, task_id: str) -> None:
        heartbeat = asyncio.create_task(self._heartbeat_loop(task_id))
        try:
            async with self.session_factory() as session:
                task = await session.get(TaskRun, task_id)
                if task is None or task.status != "Running":
                    return
                ctx = TaskContext(
                    run_id=task.run_id,
                    task_run_id=task.id,
                    task_key=task.task_key,
                    attempt=task.attempt_count,
                    params=dict(task.params),
                )
                handler_name = task.handler
            try:
                result = await self.registry.execute(handler_name, ctx)
            except Exception as exc:
                await self._finish_attempt(task_id, success=False, error=str(exc), result=None)
                return
            await self._finish_attempt(task_id, success=True, error=None, result=result)
        finally:
            heartbeat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat

    async def _heartbeat_loop(self, task_id: str) -> None:
        interval = self.settings.heartbeat_seconds
        while True:
            await asyncio.sleep(interval)
            await self.extend_lease(task_id)

    async def extend_lease(self, task_id: str) -> bool:
        now = self.now()
        async with self.session_factory() as session:
            task = await session.get(TaskRun, task_id)
            if task is None or task.status != "Running":
                return False
            if task.worker_id != self.settings.worker_id:
                return False
            expires = now + timedelta(seconds=self.settings.lease_seconds)
            task.lease_expires_at = expires
            leases = LeaseRepository(session)
            await leases.upsert(
                task_run_id=task.id,
                worker_id=self.settings.worker_id,
                now=now,
                expires_at=expires,
            )
            await session.commit()
            return True

    async def _finish_attempt(
        self,
        task_id: str,
        *,
        success: bool,
        error: str | None,
        result: dict[str, Any] | None,
    ) -> None:
        now = self.now()
        async with self.session_factory() as session:
            task = await session.get(TaskRun, task_id)
            if task is None:
                return
            run = await session.get(WorkflowRun, task.run_id)
            if run is not None and (run.cancel_requested or run.status == "Canceled"):
                task.status = "Canceled"
                task.finished_at = now
                task.lease_expires_at = None
                task.worker_id = None
                await LeaseRepository(session).delete_for_task(task.id)
                await self._close_attempt_log(session, task, now, "Canceled", error)
                await session.commit()
                return
            if task.status != "Running":
                return

            await LeaseRepository(session).delete_for_task(task.id)
            task.lease_expires_at = None
            task.worker_id = None

            if success:
                task.status = "Succeeded"
                task.finished_at = now
                task.error = None
                task.result = result
                await self._close_attempt_log(session, task, now, "Succeeded", None, result)
            else:
                retries_used = task.attempt_count - 1
                await self._close_attempt_log(session, task, now, "Failed", error)
                if retries_used < task.max_retries:
                    delay = compute_backoff(
                        task.attempt_count,
                        task.backoff_seconds,
                        jitter_ratio=0.0 if task.backoff_seconds == 0 else 0.1,
                        rng=self.rng,
                    )
                    task.status = "Pending"
                    task.error = error
                    task.next_attempt_at = now + timedelta(seconds=delay)
                else:
                    task.status = "Failed"
                    task.finished_at = now
                    task.error = error
            await session.commit()
        await self._refresh_run_for_task(task_id)

    async def _close_attempt_log(
        self,
        session: AsyncSession,
        task: TaskRun,
        now: datetime,
        status: str,
        error: str | None,
        result: dict[str, Any] | None = None,
    ) -> None:
        logs = AttemptLogRepository(session)
        entries = await logs.for_run(task.run_id)
        for entry in reversed(entries):
            if (
                entry.task_run_id == task.id
                and entry.attempt == task.attempt_count
                and entry.status == "Running"
            ):
                entry.status = status
                entry.finished_at = now
                entry.error = error
                if result is not None:
                    entry.detail = result
                return

    async def _refresh_run_for_task(self, task_id: str) -> None:
        async with self.session_factory() as session:
            task = await session.get(TaskRun, task_id)
            if task is None:
                return
            await self._refresh_run(session, task.run_id)
            await session.commit()

    async def _refresh_active_runs(self) -> None:
        async with self.session_factory() as session:
            runs = RunRepository(session)
            active = [
                run
                for run in await runs.list_all()
                if run.status not in RUN_TERMINAL
            ]
            for run in active:
                await self._refresh_run(session, run.id)
            await session.commit()

    async def _refresh_run(self, session: AsyncSession, run_id: str) -> None:
        run = await RunRepository(session).get(run_id)
        if run is None or run.status in RUN_TERMINAL:
            return
        workflow = await WorkflowRepository(session).get(run.workflow_id)
        if workflow is None:
            return
        now = self.now()
        statuses = {task.task_key: task.status for task in run.tasks}

        if run.cancel_requested:
            for task in run.tasks:
                if task.status not in TASK_TERMINAL:
                    task.status = "Canceled"
                    task.finished_at = now
            run.status = "Canceled"
            run.finished_at = now
            return

        skip_keys = skip_keys_after_failure(task_specs(workflow), statuses)
        if skip_keys:
            for task in run.tasks:
                if task.task_key in skip_keys and task.status not in TASK_TERMINAL:
                    task.status = "Skipped"
                    task.finished_at = now
                    task.error = "Skipped because an upstream dependency failed"
            statuses = {task.task_key: task.status for task in run.tasks}

        if any(task.status == "Running" for task in run.tasks):
            run.status = "Running"
            run.started_at = run.started_at or now
            return

        if any(task.status == "Pending" for task in run.tasks):
            ready = ready_task_keys(task_specs(workflow), statuses)
            waiting_retry = any(
                task.status == "Pending"
                and task.next_attempt_at is not None
                and _aware(task.next_attempt_at) > now
                for task in run.tasks
            )
            if ready or waiting_retry or any(task.status == "Pending" for task in run.tasks):
                if any(task.status in {"Succeeded", "Failed", "Skipped"} for task in run.tasks):
                    run.status = "Running"
                    run.started_at = run.started_at or now
                return

        failed = any(task.status == "Failed" for task in run.tasks)
        canceled = any(task.status == "Canceled" for task in run.tasks)
        if failed:
            run.status = "Failed"
            run.finished_at = now
            run.error = "One or more tasks failed"
        elif canceled:
            run.status = "Canceled"
            run.finished_at = now
        else:
            run.status = "Succeeded"
            run.finished_at = now
            run.error = None

    async def _fire_due_cron(self) -> int:
        now = self.now()
        fired = 0
        async with self.session_factory() as session:
            workflows = WorkflowRepository(session)
            due = await workflows.due_cron_workflows(now)
            for workflow in due:
                if not workflow.cron_expression:
                    continue
                parsed = CronExpression.parse(workflow.cron_expression)
                # Idempotent tick: advance next_run_at before creating the run so a
                # second tick in the same minute cannot fire again.
                workflow.last_scheduled_at = now
                workflow.next_run_at = parsed.next_after(now)
                workflow.updated_at = now
                await self.create_run(session, workflow, trigger="cron")
                fired += 1
            await session.commit()
        self.metrics_cron_fired += fired
        return fired

    async def _has_future_retries(self) -> bool:
        now = self.now()
        async with self.session_factory() as session:
            pending = await TaskRepository(session).pending_for_active_runs()
            return any(
                task.next_attempt_at is not None and _aware(task.next_attempt_at) > now
                for task in pending
            )

    async def _advance_waiting_retries(self) -> None:
        now = self.now()
        async with self.session_factory() as session:
            pending = await TaskRepository(session).pending_for_active_runs()
            future = [
                _aware(task.next_attempt_at)
                for task in pending
                if task.next_attempt_at is not None and _aware(task.next_attempt_at) > now
            ]
        if not future:
            return
        target = min(future)
        clock = self.clock
        advance = getattr(clock, "advance", None)
        set_clock = getattr(clock, "set", None)
        if callable(advance) and hasattr(clock, "now"):
            delta = target - clock.now()
            if delta.total_seconds() > 0:
                advance(delta)
                return
        if callable(set_clock):
            set_clock(target)

    async def _has_active_runs(self) -> bool:
        async with self.session_factory() as session:
            runs = await RunRepository(session).list_all()
            return any(run.status not in RUN_TERMINAL for run in runs)


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value
