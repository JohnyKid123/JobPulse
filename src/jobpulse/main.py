"""FastAPI application factory."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from jobpulse import __version__
from jobpulse.api.errors import install_error_handlers
from jobpulse.api.routers import ops, runs, scheduler, workflows
from jobpulse.config import Settings
from jobpulse.db.session import create_engine, create_session_factory, init_db
from jobpulse.domain.clock import Clock
from jobpulse.engine.handlers import HandlerRegistry, default_registry
from jobpulse.engine.runtime import Runtime


def create_app(
    settings: Settings | None = None,
    *,
    clock: Clock | None = None,
    registry: HandlerRegistry | None = None,
) -> FastAPI:
    resolved = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = create_engine(resolved)
        session_factory = create_session_factory(engine)
        await init_db(engine)
        runtime = Runtime(
            settings=resolved,
            session_factory=session_factory,
            clock=clock,
            registry=registry or default_registry(),
        )
        app.state.settings = resolved
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.runtime = runtime
        await runtime.start()
        try:
            yield
        finally:
            await runtime.stop()
            await engine.dispose()

    app = FastAPI(
        title="JobPulse",
        version=__version__,
        description=(
            "Async distributed cron and DAG task orchestrator with topological "
            "scheduling, retry backoff, worker leases, and crash recovery."
        ),
        lifespan=lifespan,
        contact={"name": "JobPulse"},
        license_info={"name": "MIT"},
    )
    install_error_handlers(app)
    app.include_router(workflows.router)
    app.include_router(runs.router)
    app.include_router(scheduler.router)
    app.include_router(ops.router)
    return app


app = create_app()
