"""Deterministic DAG engine tests."""

from __future__ import annotations

import pytest

from jobpulse.domain.dag import (
    CycleError,
    DagValidationError,
    TaskSpec,
    UnknownDependencyError,
    ready_task_keys,
    skip_keys_after_failure,
    topological_sort,
    validate_dag,
)


def _diamond() -> list[TaskSpec]:
    return [
        TaskSpec("A"),
        TaskSpec("B", ("A",)),
        TaskSpec("C", ("A",)),
        TaskSpec("D", ("B", "C")),
    ]


def test_topological_order_for_linear_chain() -> None:
    tasks = [TaskSpec("C", ("B",)), TaskSpec("A"), TaskSpec("B", ("A",))]
    assert topological_sort(tasks) == ["A", "B", "C"]


def test_diamond_topological_order_is_stable() -> None:
    assert topological_sort(_diamond()) == ["A", "B", "C", "D"]


def test_cycle_detection_reports_path() -> None:
    tasks = [
        TaskSpec("A", ("C",)),
        TaskSpec("B", ("A",)),
        TaskSpec("C", ("B",)),
    ]
    with pytest.raises(CycleError) as exc:
        validate_dag(tasks)
    cycle = exc.value.cycle
    assert cycle[0] == cycle[-1]
    assert set(cycle[:-1]) == {"A", "B", "C"}


def test_self_cycle_is_rejected() -> None:
    with pytest.raises(CycleError) as exc:
        validate_dag([TaskSpec("A", ("A",))])
    assert exc.value.cycle[0] == "A"
    assert exc.value.cycle[-1] == "A"


def test_unknown_dependency_is_rejected() -> None:
    with pytest.raises(UnknownDependencyError) as exc:
        validate_dag([TaskSpec("A", ("missing",))])
    assert exc.value.missing == "missing"


def test_empty_workflow_is_rejected() -> None:
    with pytest.raises(DagValidationError):
        validate_dag([])


def test_ready_nodes_wait_for_all_diamond_parents() -> None:
    tasks = _diamond()
    pending = {"A": "Pending", "B": "Pending", "C": "Pending", "D": "Pending"}
    assert ready_task_keys(tasks, pending) == ["A"]
    assert ready_task_keys(
        tasks, {"A": "Succeeded", "B": "Pending", "C": "Pending", "D": "Pending"}
    ) == ["B", "C"]
    assert ready_task_keys(
        tasks, {"A": "Succeeded", "B": "Succeeded", "C": "Pending", "D": "Pending"}
    ) == ["C"]
    assert ready_task_keys(
        tasks, {"A": "Succeeded", "B": "Succeeded", "C": "Succeeded", "D": "Pending"}
    ) == ["D"]


def test_failure_skip_propagates_through_diamond() -> None:
    tasks = _diamond()
    skipped = skip_keys_after_failure(
        tasks,
        {"A": "Succeeded", "B": "Failed", "C": "Pending", "D": "Pending"},
    )
    assert skipped == ["D"]
    skipped_root = skip_keys_after_failure(
        tasks,
        {"A": "Failed", "B": "Pending", "C": "Pending", "D": "Pending"},
    )
    assert skipped_root == ["B", "C", "D"]
