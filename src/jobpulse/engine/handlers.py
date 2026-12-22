"""Pluggable task handlers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import httpx

HandlerFn = Callable[["TaskContext"], Awaitable[dict[str, Any]]]


class TaskHandlerError(Exception):
    """Raised when a task handler fails in a retryable or permanent way."""


class UnknownHandlerError(TaskHandlerError):
    """Raised when a workflow references an unregistered handler."""


@dataclass(slots=True)
class TaskContext:
    run_id: str
    task_run_id: str
    task_key: str
    attempt: int
    params: dict[str, Any] = field(default_factory=dict)


class HandlerRegistry:
    """Named handler registry, including a Python callable map for tests."""

    def __init__(self) -> None:
        self._handlers: dict[str, HandlerFn] = {}
        self._callables: dict[str, HandlerFn] = {}
        self.register("http_webhook", http_webhook)
        self.register("shell_noop", shell_noop)
        self.register("echo", echo)
        self.register("python_callable", python_callable_dispatch)
        self.register_callable("always_succeed", always_succeed)
        self.register_callable("always_fail", always_fail)
        self.register_callable("fail_n_times", fail_n_times)
        self.register_callable("record_order", record_order)
        self.register_callable("sleep", sleep_handler)

    def register(self, name: str, handler: HandlerFn) -> None:
        self._handlers[name] = handler

    def register_callable(self, name: str, handler: HandlerFn) -> None:
        self._callables[name] = handler

    def get(self, name: str) -> HandlerFn:
        try:
            return self._handlers[name]
        except KeyError as exc:
            raise UnknownHandlerError(f"Unknown handler '{name}'") from exc

    def known_handlers(self) -> frozenset[str]:
        return frozenset(self._handlers)

    async def execute(self, name: str, ctx: TaskContext) -> dict[str, Any]:
        handler = self.get(name)
        result = await handler(ctx)
        return result if isinstance(result, dict) else {"result": result}

    async def python_callable_dispatch(self, ctx: TaskContext) -> dict[str, Any]:
        callable_name = str(ctx.params.get("callable", ""))
        if not callable_name:
            raise TaskHandlerError("python_callable requires params.callable")
        try:
            handler = self._callables[callable_name]
        except KeyError as exc:
            raise UnknownHandlerError(f"Unknown python callable '{callable_name}'") from exc
        result = await handler(ctx)
        return result if isinstance(result, dict) else {"result": result}


async def python_callable_dispatch(ctx: TaskContext) -> dict[str, Any]:
    # Bound at registry construction via HandlerRegistry.execute path.
    raise TaskHandlerError("python_callable must be dispatched through HandlerRegistry")


async def http_webhook(ctx: TaskContext) -> dict[str, Any]:
    url = ctx.params.get("url")
    if not url:
        raise TaskHandlerError("http_webhook requires params.url")
    timeout = float(ctx.params.get("timeout_seconds", 10))
    payload = ctx.params.get("body", {})
    method = str(ctx.params.get("method", "POST")).upper()
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.request(method, str(url), json=payload)
    if response.status_code >= 400:
        raise TaskHandlerError(f"Webhook returned HTTP {response.status_code}")
    body: Any
    try:
        body = response.json()
    except ValueError:
        body = response.text
    return {"status_code": response.status_code, "body": body}


async def shell_noop(ctx: TaskContext) -> dict[str, Any]:
    """Safe no-op stand-in for a shell task. Does not spawn a process."""

    return {"ok": True, "echo": ctx.params.get("message", "noop")}


async def echo(ctx: TaskContext) -> dict[str, Any]:
    return {"message": ctx.params.get("message", ""), "params": dict(ctx.params)}


async def always_succeed(ctx: TaskContext) -> dict[str, Any]:
    return {"ok": True, "task_key": ctx.task_key, "attempt": ctx.attempt}


async def always_fail(ctx: TaskContext) -> dict[str, Any]:
    raise TaskHandlerError(str(ctx.params.get("error", "permanent failure")))


async def fail_n_times(ctx: TaskContext) -> dict[str, Any]:
    n = int(ctx.params.get("n", 1))
    if ctx.attempt <= n:
        raise TaskHandlerError(f"transient failure on attempt {ctx.attempt}")
    return {"ok": True, "attempt": ctx.attempt}


_ORDER_LOG: list[str] = []


def reset_order_log() -> None:
    _ORDER_LOG.clear()


def get_order_log() -> list[str]:
    return list(_ORDER_LOG)


async def record_order(ctx: TaskContext) -> dict[str, Any]:
    delay = float(ctx.params.get("delay_seconds", 0))
    if delay > 0:
        await asyncio.sleep(delay)
    _ORDER_LOG.append(ctx.task_key)
    return {"task_key": ctx.task_key, "order_index": len(_ORDER_LOG) - 1}


async def sleep_handler(ctx: TaskContext) -> dict[str, Any]:
    seconds = float(ctx.params.get("seconds", 0.1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


def bind_registry_dispatch(registry: HandlerRegistry) -> None:
    registry.register("python_callable", registry.python_callable_dispatch)


def default_registry() -> HandlerRegistry:
    registry = HandlerRegistry()
    bind_registry_dispatch(registry)
    return registry


def ensure_known_handler(registry: HandlerRegistry, name: str) -> None:
    if name not in registry.known_handlers():
        raise UnknownHandlerError(f"Unknown handler '{name}'")
