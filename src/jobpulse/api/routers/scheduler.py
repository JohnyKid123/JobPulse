"""Deterministic scheduler tick endpoint."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from jobpulse.api.deps import get_runtime
from jobpulse.api.schemas import TickResponse
from jobpulse.engine.runtime import Runtime

router = APIRouter(prefix="/api/v1/scheduler", tags=["scheduler"])


@router.post("/tick", response_model=TickResponse)
async def scheduler_tick(runtime: Runtime = Depends(get_runtime)) -> TickResponse:
    result = await runtime.tick()
    return TickResponse(**result)
