import random

import pytest

from jobqueue.backoff import BASE_SECONDS, CAP_SECONDS, backoff_delay


@pytest.mark.parametrize("attempt", [1, 2, 3, 5, 8])
def test_delay_within_full_jitter_bounds(attempt: int) -> None:
    rng = random.Random(1)
    ceiling = min(CAP_SECONDS, BASE_SECONDS * 2 ** (attempt - 1))
    samples = [backoff_delay(attempt, rng=rng) for _ in range(2000)]
    assert all(0.0 <= s <= ceiling for s in samples)
    assert max(samples) > ceiling * 0.9  # the range is really used
    assert min(samples) < ceiling * 0.1


def test_cap_applies() -> None:
    rng = random.Random(2)
    assert all(backoff_delay(20, rng=rng) <= CAP_SECONDS for _ in range(500))


def test_retry_after_is_a_minimum() -> None:
    rng = random.Random(3)
    assert all(backoff_delay(1, retry_after=120, rng=rng) >= 120 for _ in range(200))


def test_jitter_actually_varies() -> None:
    rng = random.Random(4)
    assert len({backoff_delay(4, rng=rng) for _ in range(50)}) > 1
