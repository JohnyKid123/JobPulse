"""Health and metrics endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import JSONResponse, PlainTextResponse
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from jobpulse.api.deps import get_runtime, get_session
from jobpulse.api.schemas import HealthResponse, MetricsResponse
from jobpulse.db.repositories import (
    LeaseRepository,
    RunRepository,
    TaskRepository,
    WorkflowRepository,
)
from jobpulse.engine.runtime import Runtime

router = APIRouter(tags=["ops"])


@router.get("/health", response_model=HealthResponse)
async def health(
    session: AsyncSession = Depends(get_session),
    runtime: Runtime = Depends(get_runtime),
) -> HealthResponse:
    await session.execute(text("SELECT 1"))
    return HealthResponse(status="ok", database="ok", worker_id=runtime.settings.worker_id)


@router.get("/metrics", response_model=None)
async def metrics(
    request: Request,
    format: str | None = None,
    session: AsyncSession = Depends(get_session),
    runtime: Runtime = Depends(get_runtime),
) -> Response:
    payload = await _collect_metrics(session, runtime)
    accept = request.headers.get("accept", "")
    wants_prom = format == "prometheus" or "text/plain" in accept
    if wants_prom:
        return PlainTextResponse(
            _prometheus(payload),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )
    return JSONResponse(payload.model_dump())


async def _collect_metrics(session: AsyncSession, runtime: Runtime) -> MetricsResponse:
    workflows = await WorkflowRepository(session).list_all()
    runs = RunRepository(session)
    tasks = TaskRepository(session)
    leases = LeaseRepository(session)
    runs_by_status = await runs.count_by_status()
    tasks_by_status = await tasks.count_by_status()
    return MetricsResponse(
        workflows_total=len(workflows),
        runs_total=await runs.count(),
        runs_by_status=runs_by_status,
        tasks_by_status=tasks_by_status,
        tasks_running=int(tasks_by_status.get("Running", 0)),
        leases_expired=await leases.count_expired(runtime.now()),
        scheduler_ticks=runtime.metrics_ticks,
        leases_reclaimed_total=runtime.metrics_reclaimed,
        cron_fired_total=runtime.metrics_cron_fired,
    )


def _prometheus(payload: MetricsResponse) -> str:
    lines = [
        "# HELP jobpulse_workflows_total Number of registered workflows.",
        "# TYPE jobpulse_workflows_total gauge",
        f"jobpulse_workflows_total {payload.workflows_total}",
        "# HELP jobpulse_runs_total Number of workflow runs.",
        "# TYPE jobpulse_runs_total gauge",
        f"jobpulse_runs_total {payload.runs_total}",
        "# HELP jobpulse_tasks_running Number of currently running tasks.",
        "# TYPE jobpulse_tasks_running gauge",
        f"jobpulse_tasks_running {payload.tasks_running}",
        "# HELP jobpulse_leases_expired Number of expired worker leases.",
        "# TYPE jobpulse_leases_expired gauge",
        f"jobpulse_leases_expired {payload.leases_expired}",
        "# HELP jobpulse_scheduler_ticks_total Scheduler tick invocations.",
        "# TYPE jobpulse_scheduler_ticks_total counter",
        f"jobpulse_scheduler_ticks_total {payload.scheduler_ticks}",
        "# HELP jobpulse_leases_reclaimed_total Tasks reclaimed after lease expiry.",
        "# TYPE jobpulse_leases_reclaimed_total counter",
        f"jobpulse_leases_reclaimed_total {payload.leases_reclaimed_total}",
        "# HELP jobpulse_cron_fired_total Workflow runs launched by cron.",
        "# TYPE jobpulse_cron_fired_total counter",
        f"jobpulse_cron_fired_total {payload.cron_fired_total}",
    ]
    for status, count in sorted(payload.runs_by_status.items()):
        lines.append(f'jobpulse_runs_by_status{{status="{status}"}} {count}')
    for status, count in sorted(payload.tasks_by_status.items()):
        lines.append(f'jobpulse_tasks_by_status{{status="{status}"}} {count}')
    lines.append("")
    return "\n".join(lines)
