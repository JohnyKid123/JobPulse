"""Shared fixtures for unit and integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from jobpulse.config import Settings
from jobpulse.domain.clock import FrozenClock
from jobpulse.engine.handlers import default_registry, reset_order_log
from jobpulse.main import create_app


@pytest.fixture
def clock() -> FrozenClock:
    return FrozenClock(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))


@pytest.fixture
async def app(tmp_path: Path, clock: FrozenClock) -> AsyncIterator[object]:
    reset_order_log()
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'jobpulse-test.db'}",
        lease_seconds=5,
        poll_interval_seconds=0.05,
        max_concurrent_tasks=8,
        enable_background_loops=False,
        worker_id="test-worker",
    )
    application = create_app(settings, clock=clock, registry=default_registry())
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture
async def client(app: object) -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=app)  # type: ignore[arg-type]
    async with AsyncClient(transport=transport, base_url="http://test") as async_client:
        yield async_client


async def drain(app: object) -> None:
    runtime = app.state.runtime  # type: ignore[attr-defined]
    await runtime.drain()
