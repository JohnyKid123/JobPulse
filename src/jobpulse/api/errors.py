"""RFC 7807 problem responses."""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException


class ProblemError(Exception):
    def __init__(
        self,
        *,
        status: int,
        title: str,
        detail: str,
        type_: str = "about:blank",
        extra: dict[str, Any] | None = None,
    ) -> None:
        self.status = status
        self.title = title
        self.detail = detail
        self.type = type_
        self.extra = extra or {}
        super().__init__(detail)


def problem_body(
    *,
    status: int,
    title: str,
    detail: str,
    instance: str,
    type_: str = "about:blank",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "type": type_,
        "title": title,
        "status": status,
        "detail": detail,
        "instance": instance,
    }
    if extra:
        body.update(extra)
    return body


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ProblemError)
    async def _problem_handler(request: Request, exc: ProblemError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status,
            content=problem_body(
                status=exc.status,
                title=exc.title,
                detail=exc.detail,
                instance=str(request.url.path),
                type_=exc.type,
                extra=exc.extra,
            ),
            media_type="application/problem+json",
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        title = "Not Found" if exc.status_code == 404 else "HTTP Error"
        detail = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
        return JSONResponse(
            status_code=exc.status_code,
            content=problem_body(
                status=exc.status_code,
                title=title,
                detail=detail,
                instance=str(request.url.path),
            ),
            media_type="application/problem+json",
        )

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=problem_body(
                status=422,
                title="Validation Error",
                detail="Request validation failed",
                instance=str(request.url.path),
                extra={"errors": exc.errors()},
            ),
            media_type="application/problem+json",
        )
