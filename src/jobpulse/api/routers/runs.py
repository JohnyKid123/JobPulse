"""Workflow run inspection and cancellation."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from jobpulse.api.deps import get_runtime, get_session
from jobpulse.api.errors import ProblemError
from jobpulse.api.schemas import AttemptLogOut, RunLogsOut, WorkflowRunOut
from jobpulse.api.serializers import run_out
from jobpulse.db.repositories import AttemptLogRepository, RunRepository
from jobpulse.engine.runtime import RUN_TERMINAL, Runtime

router = APIRouter(prefix="/api/v1/runs", tags=["runs"])


@router.get("", response_model=list[WorkflowRunOut])
async def list_runs(
    workflow_id: str | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[WorkflowRunOut]:
    runs = await RunRepository(session).list_all(workflow_id=workflow_id)
    return [run_out(run) for run in runs]


@router.get("/{run_id}", response_model=WorkflowRunOut)
async def get_run(run_id: str, session: AsyncSession = Depends(get_session)) -> WorkflowRunOut:
    run = await RunRepository(session).get(run_id)
    if run is None:
        raise ProblemError(status=404, title="Not Found", detail="Run not found")
    return run_out(run)


@router.post("/{run_id}/cancel", response_model=WorkflowRunOut)
async def cancel_run(
    run_id: str,
    runtime: Runtime = Depends(get_runtime),
    session: AsyncSession = Depends(get_session),
) -> WorkflowRunOut:
    existing = await RunRepository(session).get(run_id)
    if existing is None:
        raise ProblemError(status=404, title="Not Found", detail="Run not found")
    if existing.status in RUN_TERMINAL:
        raise ProblemError(
            status=409,
            title="Conflict",
            detail=f"Run is already {existing.status}",
        )
    canceled = await runtime.cancel_run(run_id)
    if canceled is None:
        raise ProblemError(status=404, title="Not Found", detail="Run not found")
    return run_out(canceled)


@router.get("/{run_id}/logs", response_model=RunLogsOut)
async def get_run_logs(
    run_id: str,
    session: AsyncSession = Depends(get_session),
) -> RunLogsOut:
    run = await RunRepository(session).get(run_id, with_tasks=False)
    if run is None:
        raise ProblemError(status=404, title="Not Found", detail="Run not found")
    logs = await AttemptLogRepository(session).for_run(run_id)
    return RunLogsOut(
        run_id=run_id,
        logs=[AttemptLogOut.model_validate(item) for item in logs],
    )
