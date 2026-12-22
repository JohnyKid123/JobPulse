"""Shared helpers for API integration tests."""

from __future__ import annotations

from typing import Any

from httpx import AsyncClient, Response


def workflow_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": "demo",
        "max_concurrency": 4,
        "tasks": [
            {
                "task_key": "A",
                "handler": "python_callable",
                "params": {"callable": "always_succeed"},
                "depends_on": [],
                "max_retries": 0,
                "backoff_seconds": 0,
            }
        ],
    }
    payload.update(overrides)
    return payload


async def create_workflow(client: AsyncClient, payload: dict[str, Any]) -> dict[str, Any]:
    response = await client.post("/api/v1/workflows", json=payload)
    assert response.status_code == 201, response.text
    return response.json()


async def trigger(client: AsyncClient, workflow_id: str) -> dict[str, Any]:
    response = await client.post(f"/api/v1/workflows/{workflow_id}/trigger")
    assert response.status_code == 200, response.text
    return response.json()


def assert_problem(response: Response, status: int) -> dict[str, Any]:
    assert response.status_code == status
    body = response.json()
    assert body["status"] == status
    assert "title" in body
    assert "detail" in body
    return body
