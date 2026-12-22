"""Exponential backoff with optional jitter."""

from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BackoffPolicy:
    """Retry delay policy for a single task."""

    backoff_seconds: float
    multiplier: float = 2.0
    max_backoff_seconds: float = 300.0
    jitter_ratio: float = 0.1


def compute_backoff(
    attempt: int,
    backoff_seconds: float,
    *,
    multiplier: float = 2.0,
    max_backoff_seconds: float = 300.0,
    jitter_ratio: float = 0.1,
    rng: random.Random | None = None,
) -> float:
    """Return the delay in seconds before the next attempt.

    `attempt` is 1-based and refers to the attempt that just failed.
    Delay grows as `backoff_seconds * multiplier^(attempt-1)`, is capped,
    then jitter in `[0, capped * jitter_ratio]` is added.
    """

    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds must be >= 0")
    if multiplier < 1:
        raise ValueError("multiplier must be >= 1")
    if max_backoff_seconds < 0:
        raise ValueError("max_backoff_seconds must be >= 0")
    if jitter_ratio < 0:
        raise ValueError("jitter_ratio must be >= 0")

    raw = backoff_seconds * (multiplier ** (attempt - 1))
    capped = min(raw, max_backoff_seconds)
    if jitter_ratio == 0 or capped == 0:
        return capped
    generator = rng if rng is not None else random.Random()
    jitter = capped * jitter_ratio * generator.random()
    return capped + jitter


def delay_for_policy(
    attempt: int,
    policy: BackoffPolicy,
    rng: random.Random | None = None,
) -> float:
    return compute_backoff(
        attempt,
        policy.backoff_seconds,
        multiplier=policy.multiplier,
        max_backoff_seconds=policy.max_backoff_seconds,
        jitter_ratio=policy.jitter_ratio,
        rng=rng,
    )
