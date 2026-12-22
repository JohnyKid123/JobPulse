"""ORM to API schema conversion."""

from __future__ import annotations

from jobpulse.api.schemas import TaskRunOut, WorkflowOut, WorkflowRunOut
from jobpulse.db.models import TaskRun, Workflow, WorkflowRun


def workflow_out(workflow: Workflow) -> WorkflowOut:
    return WorkflowOut.model_validate(workflow)


def task_out(task: TaskRun) -> TaskRunOut:
    return TaskRunOut.model_validate(task)


def run_out(run: WorkflowRun) -> WorkflowRunOut:
    tasks = sorted(run.tasks, key=lambda item: item.task_key)
    return WorkflowRunOut(
        id=run.id,
        run_id=run.id,
        workflow_id=run.workflow_id,
        status=run.status,
        trigger=run.trigger,
        created_at=run.created_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        error=run.error,
        tasks=[task_out(task) for task in tasks],
    )
