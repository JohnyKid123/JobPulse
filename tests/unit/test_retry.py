"""Retry backoff bound tests."""

from __future__ import annotations

import random

import pytest

from jobpulse.domain.retry import compute_backoff


def test_exponential_growth_without_jitter() -> None:
    assert compute_backoff(1, 2.0, jitter_ratio=0) == 2.0
    assert compute_backoff(2, 2.0, jitter_ratio=0) == 4.0
    assert compute_backoff(3, 2.0, jitter_ratio=0) == 8.0


def test_backoff_is_capped() -> None:
    assert compute_backoff(8, 2.0, jitter_ratio=0, max_backoff_seconds=10) == 10


def test_jitter_stays_within_bounds() -> None:
    rng = random.Random(7)
    delay = compute_backoff(2, 4.0, jitter_ratio=0.25, rng=rng)
    assert 8.0 <= delay <= 10.0


def test_zero_backoff_stays_zero() -> None:
    assert compute_backoff(3, 0.0, jitter_ratio=0.5, rng=random.Random(1)) == 0.0


def test_invalid_attempt_rejected() -> None:
    with pytest.raises(ValueError):
        compute_backoff(0, 1.0)
