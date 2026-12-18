"""Proves the queue guarantees in DESIGN.md at the store level (no HTTP, no worker).

Each test names the guarantee it protects. Real Postgres via the `clean_db` fixture.
"""

from __future__ import annotations

import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import Engine, text

from jobqueue import models
from jobqueue.store import EnqueueResult, JobStore


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def _make_due(engine: Engine, job_id: uuid.UUID) -> None:
    """Skip the retry backoff so the job can be claimed right now."""
    with engine.begin() as conn:
        conn.execute(text("UPDATE jobs SET run_at = now() WHERE id = :id"), {"id": job_id})


def _expire_lease(engine: Engine, job_id: uuid.UUID) -> None:
    """Simulate a crashed worker: its lease ran out without a heartbeat."""
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = :id"),
            {"id": job_id},
        )


def _claim_one(store: JobStore, worker: str = "w1") -> uuid.UUID:
    job = store.claim(worker)
    assert job is not None
    return job.id


# --------------------------------------------------------------- idempotency


def test_enqueue_creates_queued_job(store: JobStore) -> None:
    res = store.enqueue("send", {"n": 1})
    assert res.created and not res.conflict
    assert res.job.status == models.QUEUED
    assert res.job.attempts == 0


def test_same_key_same_request_replays_original(store: JobStore) -> None:
    first = store.enqueue("send", {"n": 1}, idempotency_key="k", request_hash="h")
    second = store.enqueue("send", {"n": 1}, idempotency_key="k", request_hash="h")
    assert first.created
    assert not second.created and not second.conflict
    assert second.job.id == first.job.id


def test_same_key_different_request_is_conflict(store: JobStore) -> None:
    first = store.enqueue("send", {"n": 1}, idempotency_key="k", request_hash="h1")
    second = store.enqueue("send", {"n": 2}, idempotency_key="k", request_hash="h2")
    assert not second.created and second.conflict
    assert second.job.id == first.job.id


def test_concurrent_duplicate_submissions_create_one_job(store: JobStore, clean_db: Engine) -> None:
    def submit(_: int) -> EnqueueResult:
        return store.enqueue("send", {"n": 1}, idempotency_key="same", request_hash="h")

    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(submit, range(10)))

    assert sum(r.created for r in results) == 1
    assert len({r.job.id for r in results}) == 1
    with clean_db.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM jobs")).scalar_one() == 1


# --------------------------------------------------------------------- claim


def test_claim_returns_none_when_nothing_due(store: JobStore) -> None:
    assert store.claim("w1") is None
    store.enqueue("later", {}, run_at=datetime.now(UTC) + timedelta(hours=1))
    assert store.claim("w1") is None


def test_claim_order_is_priority_then_run_at(store: JobStore) -> None:
    store.enqueue("low", {}, priority=1)
    high = store.enqueue("high", {}, priority=9).job
    store.enqueue("future", {}, priority=99, run_at=datetime.now(UTC) + timedelta(hours=1))
    first = store.claim("w1")
    assert first is not None and first.id == high.id
    second = store.claim("w1")
    assert second is not None and second.name == "low"
    assert store.claim("w1") is None  # the future job is not due


def test_claim_sets_lease_and_counts_attempt(store: JobStore) -> None:
    store.enqueue("send", {})
    job = store.claim("w1")
    assert job is not None
    assert job.status == models.RUNNING
    assert job.attempts == 1
    assert job.locked_by == "w1" and job.lease_token is not None
    assert len(store.attempt_history(job.id)) == 1


def test_concurrent_claims_never_share_a_job(store: JobStore) -> None:
    total = 50
    for i in range(total):
        store.enqueue("send", {"i": i})

    def drain(worker: str) -> list[uuid.UUID]:
        got: list[uuid.UUID] = []
        while (job := store.claim(worker)) is not None:
            got.append(job.id)
        return got

    with ThreadPoolExecutor(max_workers=8) as pool:
        batches = list(pool.map(drain, [f"w{i}" for i in range(8)]))

    claimed = [job_id for batch in batches for job_id in batch]
    assert len(claimed) == total  # nothing lost
    assert len(set(claimed)) == total  # nothing claimed twice


# ------------------------------------------------------------ heartbeat/fence


def test_heartbeat_only_works_for_current_lease_holder(store: JobStore) -> None:
    store.enqueue("send", {})
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    assert store.heartbeat(job.id, job.lease_token) is True
    assert store.heartbeat(job.id, uuid.uuid4()) is False


def test_complete_with_wrong_token_is_rejected(store: JobStore) -> None:
    store.enqueue("send", {})
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    assert store.complete(job.id, uuid.uuid4(), {"x": 1}) is False
    assert store.complete(job.id, job.lease_token, {"ok": True}) is True
    done = store.get(job.id)
    assert done is not None
    assert done.status == models.SUCCEEDED and done.result == {"ok": True}


# ------------------------------------------------------------- crash recovery


def test_crashed_worker_job_is_requeued_and_old_worker_is_fenced(
    store: JobStore, clean_db: Engine
) -> None:
    store.enqueue("send", {})
    old = store.claim("w1")
    assert old is not None and old.lease_token is not None

    _expire_lease(clean_db, old.id)
    reaped = store.reap()
    assert reaped.requeued == 1 and reaped.dead == 0

    _make_due(clean_db, old.id)
    new = store.claim("w2")
    assert new is not None and new.id == old.id and new.attempts == 2
    assert new.lease_token is not None

    # The zombie worker wakes up late: its result must be discarded.
    assert store.complete(old.id, old.lease_token, {"from": "zombie"}) is False
    assert store.complete(new.id, new.lease_token, {"from": "w2"}) is True

    outcomes = [a.outcome for a in store.attempt_history(old.id)]
    assert outcomes == [models.OUTCOME_LEASE_EXPIRED, models.OUTCOME_SUCCEEDED]


def test_reap_ignores_live_leases(store: JobStore) -> None:
    store.enqueue("send", {})
    store.claim("w1")
    reaped = store.reap()
    assert reaped.requeued == 0 and reaped.dead == 0


def test_repeated_crashes_end_in_dead_letter(store: JobStore, clean_db: Engine) -> None:
    job_id = store.enqueue("poison", {}, max_attempts=2).job.id
    for expected_requeued, expected_dead in ((1, 0), (0, 1)):
        _make_due(clean_db, job_id)
        _claim_one(store)
        _expire_lease(clean_db, job_id)
        reaped = store.reap()
        assert (reaped.requeued, reaped.dead) == (expected_requeued, expected_dead)
    dead = store.get(job_id)
    assert dead is not None and dead.status == models.DEAD


# ------------------------------------------------------------ retry / dead letter


def test_fail_retries_then_dead_letters(store: JobStore, clean_db: Engine) -> None:
    job_id = store.enqueue("send", {}, max_attempts=2).job.id

    first = store.claim("w1")
    assert first is not None and first.lease_token is not None
    assert store.fail(job_id, first.lease_token, "boom") == "retried"
    after_first = store.get(job_id)
    assert after_first is not None
    assert after_first.status == models.QUEUED and after_first.last_error == "boom"
    assert after_first.lease_token is None

    _make_due(clean_db, job_id)
    second = store.claim("w1")
    assert second is not None and second.lease_token is not None
    assert store.fail(job_id, second.lease_token, "boom again") == "dead"
    dead = store.get(job_id)
    assert dead is not None and dead.status == models.DEAD


def test_permanent_failure_skips_retries(store: JobStore) -> None:
    store.enqueue("send", {}, max_attempts=5)
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    assert store.fail(job.id, job.lease_token, "bad payload", retryable=False) == "dead"


def test_fail_with_stale_token_returns_none(store: JobStore) -> None:
    store.enqueue("send", {})
    job = store.claim("w1")
    assert job is not None
    assert store.fail(job.id, uuid.uuid4(), "late") is None


def test_retry_dead_resets_attempts_and_keeps_history(store: JobStore) -> None:
    job_id = store.enqueue("send", {}, max_attempts=1).job.id
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    assert store.fail(job_id, job.lease_token, "boom") == "dead"

    revived = store.retry_dead(job_id)
    assert revived is not None
    assert revived.status == models.QUEUED and revived.attempts == 0
    assert len(store.attempt_history(job_id)) == 1  # history is kept


def test_retry_dead_only_works_on_dead_jobs(store: JobStore) -> None:
    job_id = store.enqueue("send", {}).job.id
    assert store.retry_dead(job_id) is None
