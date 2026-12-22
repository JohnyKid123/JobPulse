"""Workflow registration, listing, and DAG rejection."""

from __future__ import annotations

from httpx import AsyncClient

from tests.integration.helpers import assert_problem, create_workflow, workflow_payload


async def test_register_list_get_delete_workflow(client: AsyncClient) -> None:
    created = await create_workflow(client, workflow_payload(name="etl"))
    listed = await client.get("/api/v1/workflows")
    assert listed.status_code == 200
    assert any(item["id"] == created["id"] for item in listed.json())

    fetched = await client.get(f"/api/v1/workflows/{created['id']}")
    assert fetched.status_code == 200
    assert fetched.json()["name"] == "etl"

    deleted = await client.delete(f"/api/v1/workflows/{created['id']}")
    assert deleted.status_code == 204
    missing = await client.get(f"/api/v1/workflows/{created['id']}")
    assert_problem(missing, 404)


async def test_cyclic_dag_is_rejected(client: AsyncClient) -> None:
    payload = workflow_payload(
        tasks=[
            {
                "task_key": "A",
                "handler": "echo",
                "params": {},
                "depends_on": ["B"],
                "max_retries": 0,
                "backoff_seconds": 0,
            },
            {
                "task_key": "B",
                "handler": "echo",
                "params": {},
                "depends_on": ["A"],
                "max_retries": 0,
                "backoff_seconds": 0,
            },
        ]
    )
    response = await client.post("/api/v1/workflows", json=payload)
    body = assert_problem(response, 422)
    assert "cycle" in body["detail"].lower() or "Cyclic" in body["title"]


async def test_unknown_dependency_is_rejected(client: AsyncClient) -> None:
    payload = workflow_payload(
        tasks=[
            {
                "task_key": "A",
                "handler": "echo",
                "params": {},
                "depends_on": ["ghost"],
                "max_retries": 0,
                "backoff_seconds": 0,
            }
        ]
    )
    response = await client.post("/api/v1/workflows", json=payload)
    body = assert_problem(response, 422)
    assert "ghost" in body["detail"]
