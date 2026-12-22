"""End-to-end DAG execution, retries, skip propagation, and cancellation."""

from __future__ import annotations

from httpx import AsyncClient

from jobpulse.engine.handlers import get_order_log
from tests.conftest import drain
from tests.integration.helpers import create_workflow, trigger, workflow_payload


def _callable_task(
    key: str,
    callable_name: str,
    depends_on: list[str] | None = None,
    **params: object,
) -> dict[str, object]:
    payload_params = {"callable": callable_name, **params}
    return {
        "task_key": key,
        "handler": "python_callable",
        "params": payload_params,
        "depends_on": depends_on or [],
        "max_retries": 0,
        "backoff_seconds": 0,
    }


async def test_diamond_dag_executes_in_topological_order(client: AsyncClient, app: object) -> None:
    payload = workflow_payload(
        name="diamond",
        max_concurrency=4,
        tasks=[
            _callable_task("A", "record_order"),
            _callable_task("B", "record_order", ["A"]),
            _callable_task("C", "record_order", ["A"]),
            _callable_task("D", "record_order", ["B", "C"]),
        ],
    )
    workflow = await create_workflow(client, payload)
    launched = await trigger(client, workflow["id"])
    assert launched["status"] == "Pending"
    assert {task["task_key"] for task in launched["tasks"]} == {"A", "B", "C", "D"}

    await drain(app)

    run = await client.get(f"/api/v1/runs/{launched['run_id']}")
    body = run.json()
    assert body["status"] == "Succeeded"
    statuses = {task["task_key"]: task["status"] for task in body["tasks"]}
    assert statuses == {"A": "Succeeded", "B": "Succeeded", "C": "Succeeded", "D": "Succeeded"}

    order = get_order_log()
    assert order[0] == "A"
    assert order[-1] == "D"
    assert set(order[1:3]) == {"B", "C"}

    listed = await client.get("/api/v1/runs")
    assert listed.status_code == 200
    assert any(item["run_id"] == launched["run_id"] for item in listed.json())


async def test_transient_failure_retries_then_succeeds(client: AsyncClient, app: object) -> None:
    payload = workflow_payload(
        name="retry",
        tasks=[
            {
                "task_key": "flaky",
                "handler": "python_callable",
                "params": {"callable": "fail_n_times", "n": 1},
                "depends_on": [],
                "max_retries": 2,
                "backoff_seconds": 0,
            }
        ],
    )
    workflow = await create_workflow(client, payload)
    launched = await trigger(client, workflow["id"])
    await drain(app)

    run = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert run["status"] == "Succeeded"
    task = run["tasks"][0]
    assert task["status"] == "Succeeded"
    assert task["attempt_count"] == 2

    logs = (await client.get(f"/api/v1/runs/{launched['run_id']}/logs")).json()["logs"]
    statuses = [entry["status"] for entry in logs if entry["task_key"] == "flaky"]
    assert "Failed" in statuses
    assert statuses[-1] == "Succeeded"
    assert [entry["attempt"] for entry in logs if entry["status"] in {"Failed", "Succeeded"}] == [
        1,
        2,
    ]


async def test_permanent_failure_skips_downstream_and_fails_run(
    client: AsyncClient, app: object
) -> None:
    payload = workflow_payload(
        name="fail-skip",
        tasks=[
            {
                "task_key": "A",
                "handler": "python_callable",
                "params": {"callable": "always_fail"},
                "depends_on": [],
                "max_retries": 0,
                "backoff_seconds": 0,
            },
            _callable_task("B", "always_succeed", ["A"]),
            _callable_task("C", "always_succeed", ["B"]),
        ],
    )
    workflow = await create_workflow(client, payload)
    launched = await trigger(client, workflow["id"])
    await drain(app)

    run = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert run["status"] == "Failed"
    statuses = {task["task_key"]: task["status"] for task in run["tasks"]}
    assert statuses["A"] == "Failed"
    assert statuses["B"] == "Skipped"
    assert statuses["C"] == "Skipped"


async def test_cancel_pending_run(client: AsyncClient, app: object) -> None:
    workflow = await create_workflow(client, workflow_payload(name="cancel-me"))
    launched = await trigger(client, workflow["id"])
    canceled = await client.post(f"/api/v1/runs/{launched['run_id']}/cancel")
    assert canceled.status_code == 200
    body = canceled.json()
    assert body["status"] == "Canceled"
    assert all(task["status"] == "Canceled" for task in body["tasks"])

    await drain(app)
    run = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert run["status"] == "Canceled"
