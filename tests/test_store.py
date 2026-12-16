import random
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import Engine, text

from jobqueue.models import DEAD, QUEUED, RUNNING, SUCCEEDED
from jobqueue.store import JobRecord, JobStore


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(42))


def _sql(store: JobStore, stmt: str, **params: object) -> None:
    with store.engine.begin() as conn:
        conn.execute(text(stmt), params)


def expire_lease(store: JobStore, job_id: uuid.UUID) -> None:
    _sql(
        store,
        "UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id = :id",
        id=job_id,
    )


def make_due(store: JobStore, job_id: uuid.UUID) -> None:
    _sql(store, "UPDATE jobs SET run_at = now() WHERE id = :id", id=job_id)


def claim(store: JobStore, worker: str = "w1") -> JobRecord:
    job = store.claim(worker)
    assert job is not None
    return job


def get(store: JobStore, job_id: uuid.UUID) -> JobRecord:
    job = store.get(job_id)
    assert job is not None
    return job


# ---------------------------------------------------------------- idempotency


def test_enqueue_creates_queued_job(store: JobStore) -> None:
    res = store.enqueue("partner.call", {"a": 1}, priority=3, max_attempts=2)
    assert res.created and not res.conflict
    assert (res.job.status, res.job.priority, res.job.max_attempts) == (QUEUED, 3, 2)
    assert res.job.payload == {"a": 1}


def test_same_key_same_hash_replays_original(store: JobStore) -> None:
    a = store.enqueue("t", {}, idempotency_key="k", request_hash="h1")
    b = store.enqueue("t", {}, idempotency_key="k", request_hash="h1")
    assert a.created and not b.created and not b.conflict
    assert a.job.id == b.job.id


def test_same_key_different_hash_conflicts(store: JobStore) -> None:
    a = store.enqueue("t", {}, idempotency_key="k", request_hash="h1")
    b = store.enqueue("t", {"x": 1}, idempotency_key="k", request_hash="h2")
    assert b.conflict and not b.created
    assert b.job.id == a.job.id


def test_no_key_always_creates_new_job(store: JobStore) -> None:
    assert store.enqueue("t", {}).job.id != store.enqueue("t", {}).job.id


def test_replay_returns_current_state(store: JobStore) -> None:
    first = store.enqueue("t", {}, idempotency_key="k", request_hash="h")
    job = claim(store)
    assert store.complete(job.id, job.lease_token or uuid.uuid4(), {"ok": True})
    replay = store.enqueue("t", {}, idempotency_key="k", request_hash="h")
    assert replay.job.id == first.job.id and replay.job.status == SUCCEEDED


def test_concurrent_same_key_creates_one_job(store: JobStore) -> None:
    def submit(_: int) -> bool:
        return store.enqueue("t", {}, idempotency_key="dup", request_hash="h").created

    with ThreadPoolExecutor(10) as ex:
        created = list(ex.map(submit, range(50)))
    assert sum(created) == 1
    with store.engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM jobs")).scalar_one() == 1


# --------------------------------------------------------------------- claim


def test_claim_sets_lease_and_records_attempt(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store, "worker-a")
    assert job.status == RUNNING and job.attempts == 1
    assert job.lease_token is not None and job.locked_by == "worker-a"
    assert job.lease_expires_at is not None and job.started_at is not None
    (attempt,) = store.attempt_history(job.id)
    assert (attempt.attempt_no, attempt.worker_id, attempt.finished_at) == (1, "worker-a", None)


def test_claim_empty_queue_returns_none(store: JobStore) -> None:
    assert store.claim("w") is None


def test_claim_order_is_priority_then_run_at(store: JobStore) -> None:
    now = datetime.now(UTC)
    low = store.enqueue("t", {}, priority=0, run_at=now - timedelta(seconds=10)).job
    older = store.enqueue("t", {}, priority=5, run_at=now - timedelta(seconds=20)).job
    newer = store.enqueue("t", {}, priority=5, run_at=now - timedelta(seconds=5)).job
    assert [claim(store).id for _ in range(3)] == [older.id, newer.id, low.id]


def test_future_job_not_claimable_until_due(store: JobStore) -> None:
    job = store.enqueue("t", {}, run_at=datetime.now(UTC) + timedelta(hours=1)).job
    assert store.claim("w") is None
    make_due(store, job.id)
    assert claim(store).id == job.id


def test_concurrent_claims_are_exclusive(store: JobStore) -> None:
    n = 100
    for i in range(n):
        store.enqueue("t", {"i": i})

    def drain(worker: int) -> list[uuid.UUID]:
        got: list[uuid.UUID] = []
        while (job := store.claim(f"w{worker}")) is not None:
            got.append(job.id)
        return got

    with ThreadPoolExecutor(8) as ex:
        claimed = [j for batch in ex.map(drain, range(8)) for j in batch]
    assert len(claimed) == n and len(set(claimed)) == n
    with store.engine.connect() as conn:
        assert conn.execute(text("SELECT max(attempts) FROM jobs")).scalar_one() == 1


# --------------------------------------------------------- heartbeat/complete


def test_heartbeat_extends_lease(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store)
    assert job.lease_token and job.lease_expires_at
    assert store.heartbeat(job.id, job.lease_token, lease_seconds=3600)
    extended = get(store, job.id).lease_expires_at
    assert extended is not None and extended > job.lease_expires_at


def test_complete_marks_succeeded_and_closes_attempt(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store)
    assert job.lease_token
    assert store.complete(job.id, job.lease_token, {"echo": 1})
    done = get(store, job.id)
    assert done.status == SUCCEEDED and done.result == {"echo": 1}
    assert done.finished_at is not None and done.lease_token is None
    (attempt,) = store.attempt_history(job.id)
    assert attempt.outcome == "succeeded" and attempt.finished_at is not None


# -------------------------------------------------------------------- fencing


def test_stale_worker_cannot_change_state(store: JobStore) -> None:
    """DESIGN.md 6.4: A hangs, lease expires, B takes over; A's late writes are no-ops."""
    store.enqueue("t", {})
    a = claim(store, "A")
    assert a.lease_token
    expire_lease(store, a.id)
    assert store.reap().requeued == 1
    make_due(store, a.id)
    b = claim(store, "B")
    assert b.id == a.id and b.lease_token and b.lease_token != a.lease_token and b.attempts == 2

    assert store.complete(b.id, b.lease_token, {"by": "B"})

    assert not store.complete(a.id, a.lease_token, {"by": "A"})
    assert store.fail(a.id, a.lease_token, "late") is None
    assert not store.heartbeat(a.id, a.lease_token)
    final = get(store, a.id)
    assert final.status == SUCCEEDED and final.result == {"by": "B"}


def test_wrong_token_is_rejected_while_running(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store)
    assert not store.complete(job.id, uuid.uuid4(), {})
    assert store.fail(job.id, uuid.uuid4(), "x") is None
    assert get(store, job.id).status == RUNNING


# ------------------------------------------------------------- retry & backoff


def test_retryable_failure_requeues_with_backoff(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store)
    assert job.lease_token
    assert store.fail(job.id, job.lease_token, "boom", retry_after=60) == "retried"
    after = get(store, job.id)
    assert after.status == QUEUED and after.last_error == "boom" and after.lease_token is None
    with store.engine.connect() as conn:
        far = conn.execute(
            text("SELECT run_at >= now() + interval '55 seconds' FROM jobs WHERE id = :id"),
            {"id": job.id},
        ).scalar_one()
    assert far  # retry_after honoured as a minimum
    assert store.claim("w") is None  # not due yet
    (attempt,) = store.attempt_history(job.id)
    assert attempt.outcome == "retryable_failure" and attempt.error == "boom"


def test_permanent_failure_goes_straight_to_dead(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store)
    assert job.lease_token
    assert store.fail(job.id, job.lease_token, "bad request", retryable=False) == "dead"
    dead = get(store, job.id)
    assert dead.status == DEAD and dead.attempts == 1 and dead.finished_at is not None


def test_attempts_exhausted_goes_dead(store: JobStore) -> None:
    job_id = store.enqueue("t", {}, max_attempts=2).job.id
    for expected in ("retried", "dead"):
        make_due(store, job_id)
        job = claim(store)
        assert job.lease_token
        assert store.fail(job.id, job.lease_token, "err") == expected
    assert get(store, job_id).status == DEAD
    assert [a.attempt_no for a in store.attempt_history(job_id)] == [1, 2]


# --------------------------------------------------------------------- reaper


def test_reaper_requeues_expired_lease_and_records_it(store: JobStore) -> None:
    store.enqueue("t", {})
    job = claim(store, "crashy")
    expire_lease(store, job.id)
    result = store.reap()
    assert (result.requeued, result.dead) == (1, 0)
    after = get(store, job.id)
    assert after.status == QUEUED and after.attempts == 1  # the crash consumed an attempt
    (attempt,) = store.attempt_history(job.id)
    assert attempt.outcome == "lease_expired" and attempt.finished_at is not None


def test_reaper_ignores_live_leases(store: JobStore) -> None:
    store.enqueue("t", {})
    claim(store)
    assert store.reap().requeued == 0


def test_reaper_kills_poison_pill_at_attempt_limit(store: JobStore) -> None:
    job_id = store.enqueue("t", {}, max_attempts=2).job.id
    for _ in range(2):
        make_due(store, job_id)
        claim(store)
        expire_lease(store, job_id)
        store.reap()
    assert get(store, job_id).status == DEAD
    outcomes = [a.outcome for a in store.attempt_history(job_id)]
    assert outcomes == ["lease_expired", "lease_expired"]


def test_concurrent_reapers_handle_each_job_once(store: JobStore) -> None:
    ids = []
    for _ in range(20):
        store.enqueue("t", {})
        ids.append(claim(store).id)
    for job_id in ids:
        expire_lease(store, job_id)

    with ThreadPoolExecutor(2) as ex:
        results = list(ex.map(lambda _: store.reap(), range(2)))
    assert sum(r.requeued + r.dead for r in results) == 20
    for job_id in ids:
        assert len(store.attempt_history(job_id)) == 1


# ---------------------------------------------------------------- manual retry


def test_manual_retry_requeues_dead_job_and_keeps_history(store: JobStore) -> None:
    job_id = store.enqueue("t", {}, max_attempts=1).job.id
    job = claim(store)
    assert job.lease_token
    assert store.fail(job.id, job.lease_token, "err") == "dead"

    retried = store.retry_dead(job_id)
    assert retried is not None
    assert (retried.status, retried.attempts, retried.finished_at) == (QUEUED, 0, None)

    again = claim(store)
    assert again.attempts == 1
    assert [a.attempt_no for a in store.attempt_history(job_id)] == [1, 1]  # history kept


def test_manual_retry_only_for_dead_jobs(store: JobStore) -> None:
    job_id = store.enqueue("t", {}).job.id
    assert store.retry_dead(job_id) is None  # queued
    claim(store)
    assert store.retry_dead(job_id) is None  # running
    assert store.retry_dead(uuid.uuid4()) is None  # unknown
