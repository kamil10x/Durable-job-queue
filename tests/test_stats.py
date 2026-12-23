"""GET /stats data (JobStore.stats): counts, lag, throughput, and the health verdict."""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import Engine, text

from jobqueue.store import JobStore, compute_status


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def test_empty_system_is_ok(store: JobStore) -> None:
    s = store.stats()
    assert s.by_status == {"queued": 0, "running": 0, "succeeded": 0, "dead": 0}
    assert (s.ready, s.scheduled, s.running, s.dead) == (0, 0, 0, 0)
    assert s.oldest_ready_age_seconds is None and s.oldest_dead_age_seconds is None
    assert s.status == "ok" and s.reasons == []


def test_counts_each_state(store: JobStore) -> None:
    future = datetime.now(UTC) + timedelta(hours=1)
    for _ in range(3):
        store.enqueue("send", {})
    store.enqueue("later", {}, run_at=future)
    done = store.claim("w1")
    assert done is not None and done.lease_token is not None
    store.complete(done.id, done.lease_token, {})
    assert store.claim("w1") is not None  # stays running
    store.worker_heartbeat("w1", None)

    s = store.stats()
    assert s.by_status == {"queued": 2, "running": 1, "succeeded": 1, "dead": 0}
    assert (s.ready, s.scheduled, s.running, s.expired_leases) == (1, 1, 1, 0)
    assert s.succeeded_last_1m == 1 and s.succeeded_last_5m == 1
    assert s.failed_attempts_last_1m == 0
    assert s.active_workers == 1
    assert s.oldest_ready_age_seconds is not None and s.oldest_ready_age_seconds >= 0


def test_failed_attempts_are_counted(store: JobStore) -> None:
    store.enqueue("send", {})
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    store.fail(job.id, job.lease_token, "boom")
    s = store.stats()
    assert s.failed_attempts_last_1m == 1 and s.failed_attempts_last_5m == 1


def test_dead_jobs_make_status_degraded(store: JobStore) -> None:
    store.enqueue("send", {}, max_attempts=1)
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    store.fail(job.id, job.lease_token, "boom")
    s = store.stats()
    assert s.dead == 1 and s.oldest_dead_age_seconds is not None
    assert s.status == "degraded" and any("dead" in r for r in s.reasons)


def test_ready_jobs_without_workers_is_critical(store: JobStore) -> None:
    store.enqueue("send", {})
    s = store.stats()
    assert s.status == "critical" and any("no worker" in r for r in s.reasons)


def test_ready_jobs_with_a_live_worker_is_ok(store: JobStore) -> None:
    store.enqueue("send", {})
    store.worker_heartbeat("w1", None)
    s = store.stats()
    assert s.ready == 1 and s.active_workers == 1
    assert s.status == "ok" and s.reasons == []


def test_old_ready_job_makes_status_degraded(store: JobStore, clean_db: Engine) -> None:
    store.enqueue("send", {})
    with clean_db.begin() as conn:
        conn.execute(text("UPDATE jobs SET run_at = now() - interval '5 minutes'"))
    store.worker_heartbeat("w1", None)
    s = store.stats()
    assert s.status == "degraded" and any("waited" in r for r in s.reasons)


def test_expired_lease_makes_status_degraded(store: JobStore, clean_db: Engine) -> None:
    store.enqueue("send", {})
    assert store.claim("w1") is not None
    with clean_db.begin() as conn:
        conn.execute(text("UPDATE jobs SET lease_expires_at = now() - interval '1 second'"))
    store.worker_heartbeat("w1", None)
    s = store.stats()
    assert s.expired_leases == 1
    assert s.status == "degraded" and any("expired lease" in r for r in s.reasons)


def test_compute_status_critical_outranks_degraded() -> None:
    status, reasons = compute_status(
        ready=3,
        active_workers=0,
        oldest_ready_age_seconds=500.0,
        dead=1,
        expired_leases=0,
        lag_threshold_seconds=60.0,
    )
    assert status == "critical" and len(reasons) == 3
