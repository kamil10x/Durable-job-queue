"""Retry backoff: exponential with full jitter (DESIGN.md 7.1)."""

from __future__ import annotations

import random

BASE_SECONDS = 5.0
CAP_SECONDS = 15 * 60.0

_DEFAULT_RNG = random.Random()


def backoff_delay(
    attempt: int,
    *,
    base: float = BASE_SECONDS,
    cap: float = CAP_SECONDS,
    retry_after: float | None = None,
    rng: random.Random | None = None,
) -> float:
    """Delay in seconds before retrying after `attempt` (1-based) failed.

    delay = U(0, min(cap, base * 2**(attempt-1))); a partner-supplied `retry_after`
    acts as a minimum.
    """
    r = rng if rng is not None else _DEFAULT_RNG
    ceiling = min(cap, base * 2 ** max(attempt - 1, 0))
    delay = r.uniform(0.0, ceiling)
    if retry_after is not None:
        delay = max(delay, retry_after)
    return delay
