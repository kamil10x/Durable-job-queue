"""Worker behaviour: success, failure mapping, heartbeat, and fencing."""

from __future__ import annotations

import random
import time
from typing import Any

import pytest
from sqlalchemy import Engine, text

from jobqueue import models
from jobqueue.store import JobRecord, JobStore
from jobqueue.worker import PermanentError, RetryableError, Worker


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def test_run_once_returns_false_when_idle(store: JobStore) -> None:
    assert Worker(store, {}).run_once() is False


def test_successful_job_stores_result(store: JobStore) -> None:
    def echo(job: JobRecord) -> dict[str, Any]:
        return {"echo": job.payload}

    job_id = store.enqueue("echo", {"a": 1}).job.id
    assert Worker(store, {"echo": echo}).run_once() is True
    done = store.get(job_id)
    assert done is not None
    assert done.status == models.SUCCEEDED and done.result == {"echo": {"a": 1}}


def test_retryable_error_requeues_job(store: JobStore) -> None:
    def flaky(job: JobRecord) -> dict[str, Any]:
        raise RetryableError("partner 503")

    job_id = store.enqueue("flaky", {}).job.id
    Worker(store, {"flaky": flaky}).run_once()
    job = store.get(job_id)
    assert job is not None
    assert job.status == models.QUEUED and job.last_error == "partner 503"


def test_unexpected_exception_is_treated_as_retryable(store: JobStore) -> None:
    def buggy(job: JobRecord) -> dict[str, Any]:
        raise ValueError("boom")

    job_id = store.enqueue("buggy", {}).job.id
    Worker(store, {"buggy": buggy}).run_once()
    job = store.get(job_id)
    assert job is not None
    assert job.status == models.QUEUED and job.last_error == "ValueError: boom"


def test_permanent_error_goes_straight_to_dead(store: JobStore) -> None:
    def bad(job: JobRecord) -> dict[str, Any]:
        raise PermanentError("invalid payload")

    job_id = store.enqueue("bad", {}).job.id
    Worker(store, {"bad": bad}).run_once()
    job = store.get(job_id)
    assert job is not None and job.status == models.DEAD


def test_unknown_job_type_is_dead_lettered(store: JobStore) -> None:
    job_id = store.enqueue("nobody-handles-this", {}).job.id
    Worker(store, {}).run_once()
    job = store.get(job_id)
    assert job is not None and job.status == models.DEAD


def test_heartbeat_keeps_long_job_alive(store: JobStore) -> None:
    reaped_during_run: list[int] = []

    def slow(job: JobRecord) -> dict[str, Any]:
        time.sleep(0.8)  # far longer than the 0.3 s lease
        reaped_during_run.append(store.reap().requeued)
        return {}

    job_id = store.enqueue("slow", {}).job.id
    worker = Worker(store, {"slow": slow}, lease_seconds=0.3, heartbeat_interval=0.1)
    worker.run_once()
    assert reaped_during_run == [0]  # the lease never expired
    job = store.get(job_id)
    assert job is not None and job.status == models.SUCCEEDED


def test_worker_that_lost_its_lease_cannot_complete(store: JobStore, clean_db: Engine) -> None:
    def paused(job: JobRecord) -> dict[str, Any]:
        # Simulate a long pause: lease expires and the reaper takes the job back.
        with clean_db.begin() as conn:
            conn.execute(
                text("UPDATE jobs SET lease_expires_at = now() - interval '1 second'"),
            )
        store.reap()
        return {"late": True}

    job_id = store.enqueue("paused", {}).job.id
    Worker(store, {"paused": paused}).run_once()
    job = store.get(job_id)
    assert job is not None
    assert job.status == models.QUEUED  # not succeeded: the late result was discarded
    assert job.result is None
