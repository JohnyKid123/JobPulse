"""DAG validation, topological scheduling, and failure propagation."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field


class DagValidationError(ValueError):
    """Base error for invalid workflow graphs."""


class UnknownDependencyError(DagValidationError):
    """Raised when a task depends on a key that is not in the workflow."""

    def __init__(self, task_key: str, missing: str) -> None:
        self.task_key = task_key
        self.missing = missing
        super().__init__(f"Task '{task_key}' depends on unknown task '{missing}'")


class CycleError(DagValidationError):
    """Raised when the workflow graph contains a cycle."""

    def __init__(self, cycle: Sequence[str]) -> None:
        self.cycle = list(cycle)
        path = " -> ".join(self.cycle)
        super().__init__(f"Cyclic dependency detected: {path}")


class DuplicateTaskKeyError(DagValidationError):
    """Raised when two tasks share the same key."""

    def __init__(self, task_key: str) -> None:
        self.task_key = task_key
        super().__init__(f"Duplicate task_key '{task_key}'")


@dataclass(frozen=True, slots=True)
class TaskSpec:
    """Minimal task node used by the pure DAG engine."""

    task_key: str
    depends_on: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        object.__setattr__(self, "depends_on", tuple(self.depends_on))


SUCCESS_STATES = frozenset({"Succeeded"})
FAILURE_STATES = frozenset({"Failed", "Skipped", "Canceled"})
TERMINAL_STATES = SUCCESS_STATES | FAILURE_STATES


def _index_tasks(tasks: Sequence[TaskSpec]) -> dict[str, TaskSpec]:
    indexed: dict[str, TaskSpec] = {}
    for task in tasks:
        if task.task_key in indexed:
            raise DuplicateTaskKeyError(task.task_key)
        indexed[task.task_key] = task
    return indexed


def _assert_known_dependencies(indexed: Mapping[str, TaskSpec]) -> None:
    for task in indexed.values():
        for dep in task.depends_on:
            if dep not in indexed:
                raise UnknownDependencyError(task.task_key, dep)


def _adjacency(indexed: Mapping[str, TaskSpec]) -> dict[str, list[str]]:
    graph: dict[str, list[str]] = {key: [] for key in indexed}
    for task in indexed.values():
        for dep in task.depends_on:
            graph[dep].append(task.task_key)
    for dependents in graph.values():
        dependents.sort()
    return graph


def _find_cycle(indexed: Mapping[str, TaskSpec], remaining: Iterable[str]) -> list[str]:
    remaining_set = set(remaining)
    graph = {
        key: [dep for dep in indexed[key].depends_on if dep in remaining_set]
        for key in remaining_set
    }
    visiting: set[str] = set()
    visited: set[str] = set()
    stack: list[str] = []

    def dfs(node: str) -> list[str] | None:
        visiting.add(node)
        stack.append(node)
        for neighbor in graph[node]:
            if neighbor in visiting:
                start = stack.index(neighbor)
                cycle = stack[start:] + [neighbor]
                return cycle
            if neighbor not in visited:
                found = dfs(neighbor)
                if found is not None:
                    return found
        stack.pop()
        visiting.remove(node)
        visited.add(node)
        return None

    for node in sorted(remaining_set):
        if node not in visited:
            found = dfs(node)
            if found is not None:
                return found
    leftover = sorted(remaining_set)
    return leftover + leftover[:1]


def topological_sort(tasks: Sequence[TaskSpec]) -> list[str]:
    """Return a stable Kahn topological order, or raise on invalid graphs."""

    indexed = _index_tasks(tasks)
    _assert_known_dependencies(indexed)

    in_degree = {key: 0 for key in indexed}
    graph = _adjacency(indexed)
    for task in indexed.values():
        in_degree[task.task_key] = len(task.depends_on)

    ready = deque(sorted(key for key, degree in in_degree.items() if degree == 0))
    order: list[str] = []
    while ready:
        node = ready.popleft()
        order.append(node)
        for dependent in graph[node]:
            in_degree[dependent] -= 1
            if in_degree[dependent] == 0:
                ready.append(dependent)
        # Keep the ready queue deterministic after each release.
        ready = deque(sorted(ready))

    if len(order) != len(indexed):
        remaining = [key for key in indexed if key not in set(order)]
        raise CycleError(_find_cycle(indexed, remaining))
    return order


def validate_dag(tasks: Sequence[TaskSpec]) -> list[str]:
    """Validate uniqueness, dependency keys, and acyclicity. Return topo order."""

    if not tasks:
        raise DagValidationError("Workflow must contain at least one task")
    return topological_sort(tasks)


def ready_task_keys(
    tasks: Sequence[TaskSpec],
    statuses: Mapping[str, str],
) -> list[str]:
    """Return pending tasks whose dependencies have all succeeded."""

    indexed = _index_tasks(tasks)
    ready: list[str] = []
    for key in topological_sort(tasks):
        status = statuses.get(key, "Pending")
        if status != "Pending":
            continue
        deps = indexed[key].depends_on
        if all(statuses.get(dep) == "Succeeded" for dep in deps):
            ready.append(key)
    return ready


def skip_keys_after_failure(
    tasks: Sequence[TaskSpec],
    statuses: Mapping[str, str],
) -> list[str]:
    """Return pending/running-blocked tasks that must be skipped.

    A task is skipped when any required upstream dependency is in a permanent
    failure state (`Failed`, `Skipped`, or `Canceled`). Propagation is
    transitive so a diamond or chain collapses cleanly.
    """

    indexed = _index_tasks(tasks)
    children: dict[str, list[str]] = defaultdict(list)
    for task in indexed.values():
        for dep in task.depends_on:
            children[dep].append(task.task_key)

    blocked: set[str] = {
        key for key, status in statuses.items() if status in FAILURE_STATES
    }
    queue = deque(sorted(blocked))
    skipped: list[str] = []
    seen = set(blocked)

    while queue:
        node = queue.popleft()
        for child in sorted(children.get(node, [])):
            if child in seen:
                continue
            seen.add(child)
            child_status = statuses.get(child, "Pending")
            if child_status in TERMINAL_STATES:
                continue
            skipped.append(child)
            blocked.add(child)
            queue.append(child)
    return skipped
