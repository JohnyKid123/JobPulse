"""Lease recovery, cron ticks, health, and metrics."""

from __future__ import annotations

from datetime import timedelta

from httpx import AsyncClient

from jobpulse.domain.clock import FrozenClock
from tests.conftest import drain
from tests.integration.helpers import create_workflow, trigger, workflow_payload


async def test_expired_lease_is_reclaimed_and_task_completes(
    client: AsyncClient,
    app: object,
    clock: FrozenClock,
) -> None:
    workflow = await create_workflow(client, workflow_payload(name="lease-recovery"))
    launched = await trigger(client, workflow["id"])
    runtime = app.state.runtime  # type: ignore[attr-defined]

    claimed = await runtime.claim_ready_tasks()
    assert claimed
    running = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert running["tasks"][0]["status"] == "Running"
    assert running["tasks"][0]["worker_id"] == "test-worker"

    clock.advance(timedelta(seconds=6))
    tick = await client.post("/api/v1/scheduler/tick")
    assert tick.status_code == 200
    assert tick.json()["leases_reclaimed"] == 1

    requeued = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert requeued["tasks"][0]["status"] == "Pending"

    await drain(app)
    finished = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert finished["status"] == "Succeeded"
    assert finished["tasks"][0]["status"] == "Succeeded"

    logs = (await client.get(f"/api/v1/runs/{launched['run_id']}/logs")).json()["logs"]
    assert any(entry["status"] == "Reclaimed" for entry in logs)


async def test_cron_tick_fires_once_per_due_window(
    client: AsyncClient,
    app: object,
    clock: FrozenClock,
) -> None:
    payload = workflow_payload(name="minutely", cron_expression="* * * * *")
    workflow = await create_workflow(client, payload)
    assert workflow["next_run_at"] is not None

    first = await client.post("/api/v1/scheduler/tick")
    assert first.json()["cron_fired"] == 0

    clock.advance(timedelta(minutes=1))
    due = await client.post("/api/v1/scheduler/tick")
    assert due.json()["cron_fired"] == 1

    duplicate = await client.post("/api/v1/scheduler/tick")
    assert duplicate.json()["cron_fired"] == 0

    runs = (await client.get("/api/v1/runs", params={"workflow_id": workflow["id"]})).json()
    assert len(runs) == 1
    assert runs[0]["trigger"] == "cron"

    await drain(app)
    finished = (await client.get(f"/api/v1/runs/{runs[0]['run_id']}")).json()
    assert finished["status"] == "Succeeded"


async def test_health_and_metrics_json_and_prometheus(client: AsyncClient, app: object) -> None:
    workflow = await create_workflow(client, workflow_payload(name="metrics"))
    launched = await trigger(client, workflow["id"])
    await drain(app)
    run = (await client.get(f"/api/v1/runs/{launched['run_id']}")).json()
    assert run["status"] == "Succeeded"

    health = await client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["database"] == "ok"

    metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    body = metrics.json()
    assert body["workflows_total"] >= 1
    assert body["runs_total"] >= 1
    assert "Succeeded" in body["runs_by_status"]

    prom = await client.get("/metrics", params={"format": "prometheus"})
    assert prom.status_code == 200
    assert "text/plain" in prom.headers["content-type"]
    assert "jobpulse_workflows_total" in prom.text
    assert "jobpulse_runs_total" in prom.text

    accept = await client.get("/metrics", headers={"Accept": "text/plain"})
    assert "jobpulse_tasks_running" in accept.text
