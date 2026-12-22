"""Workflow registration endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from jobpulse.api.deps import get_runtime, get_session
from jobpulse.api.errors import ProblemError
from jobpulse.api.schemas import TriggerResponse, WorkflowCreate, WorkflowOut
from jobpulse.api.serializers import run_out, workflow_out
from jobpulse.db.models import Workflow, new_id
from jobpulse.db.repositories import RunRepository, WorkflowRepository
from jobpulse.domain.cron import CronExpression, CronParseError
from jobpulse.domain.dag import (
    CycleError,
    DagValidationError,
    DuplicateTaskKeyError,
    TaskSpec,
    UnknownDependencyError,
    validate_dag,
)
from jobpulse.engine.handlers import UnknownHandlerError, ensure_known_handler
from jobpulse.engine.runtime import Runtime

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


@router.post("", response_model=WorkflowOut, status_code=status.HTTP_201_CREATED)
async def create_workflow(
    payload: WorkflowCreate,
    session: AsyncSession = Depends(get_session),
    runtime: Runtime = Depends(get_runtime),
) -> WorkflowOut:
    specs = [
        TaskSpec(task_key=task.task_key, depends_on=tuple(task.depends_on))
        for task in payload.tasks
    ]
    try:
        validate_dag(specs)
    except CycleError as exc:
        raise ProblemError(
            status=422,
            title="Cyclic DAG",
            detail=str(exc),
            extra={"cycle": exc.cycle},
        ) from exc
    except UnknownDependencyError as exc:
        raise ProblemError(
            status=422,
            title="Unknown Dependency",
            detail=str(exc),
            extra={"task_key": exc.task_key, "missing": exc.missing},
        ) from exc
    except (DuplicateTaskKeyError, DagValidationError) as exc:
        raise ProblemError(status=422, title="Invalid DAG", detail=str(exc)) from exc

    for task in payload.tasks:
        try:
            ensure_known_handler(runtime.registry, task.handler)
        except UnknownHandlerError as exc:
            raise ProblemError(status=422, title="Unknown Handler", detail=str(exc)) from exc

    now = runtime.now()
    next_run_at = None
    if payload.cron_expression:
        try:
            parsed = CronExpression.parse(payload.cron_expression)
        except CronParseError as exc:
            raise ProblemError(status=422, title="Invalid Cron", detail=str(exc)) from exc
        next_run_at = parsed.next_after(now)

    workflow = Workflow(
        id=new_id(),
        name=payload.name,
        cron_expression=payload.cron_expression,
        max_concurrency=payload.max_concurrency,
        tasks=[task.model_dump() for task in payload.tasks],
        next_run_at=next_run_at,
        created_at=now,
        updated_at=now,
    )
    repo = WorkflowRepository(session)
    await repo.add(workflow)
    await session.commit()
    await session.refresh(workflow)
    return workflow_out(workflow)


@router.get("", response_model=list[WorkflowOut])
async def list_workflows(session: AsyncSession = Depends(get_session)) -> list[WorkflowOut]:
    workflows = await WorkflowRepository(session).list_all()
    return [workflow_out(item) for item in workflows]


@router.get("/{workflow_id}", response_model=WorkflowOut)
async def get_workflow(
    workflow_id: str,
    session: AsyncSession = Depends(get_session),
) -> WorkflowOut:
    workflow = await WorkflowRepository(session).get(workflow_id)
    if workflow is None:
        raise ProblemError(status=404, title="Not Found", detail="Workflow not found")
    return workflow_out(workflow)


@router.delete("/{workflow_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_workflow(
    workflow_id: str,
    session: AsyncSession = Depends(get_session),
) -> Response:
    repo = WorkflowRepository(session)
    workflow = await repo.get(workflow_id)
    if workflow is None:
        raise ProblemError(status=404, title="Not Found", detail="Workflow not found")
    await repo.delete(workflow)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{workflow_id}/trigger", response_model=TriggerResponse)
async def trigger_workflow(
    workflow_id: str,
    session: AsyncSession = Depends(get_session),
    runtime: Runtime = Depends(get_runtime),
) -> TriggerResponse:
    workflow = await WorkflowRepository(session).get(workflow_id)
    if workflow is None:
        raise ProblemError(status=404, title="Not Found", detail="Workflow not found")
    run = await runtime.create_run(session, workflow, trigger="manual")
    await session.commit()
    loaded = await RunRepository(session).get(run.id)
    if loaded is None:
        raise ProblemError(status=500, title="Internal Error", detail="Run was not persisted")
    serialized = run_out(loaded)
    return TriggerResponse(run_id=loaded.id, status=loaded.status, tasks=serialized.tasks)
