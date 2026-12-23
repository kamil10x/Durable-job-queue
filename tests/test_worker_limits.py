"""max_runtime (a hung job loses its lease) and worker settings validation."""

from __future__ import annotations

import random
import time
from typing import Any

import pytest
from sqlalchemy import Engine

from jobqueue import models
from jobqueue.store import JobRecord, JobStore
from jobqueue.worker import Worker


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def test_job_that_exceeds_max_runtime_is_taken_back(store: JobStore) -> None:
    reaped_during_run: list[int] = []

    def hung(job: JobRecord) -> dict[str, Any]:
        time.sleep(1.0)  # far past max_runtime; heartbeats stop at about 0.4 s
        reaped_during_run.append(store.reap().requeued)
        return {"late": True}

    job_id = store.enqueue("hung", {}).job.id
    worker = Worker(
        store, {"hung": hung}, lease_seconds=0.3, heartbeat_interval=0.1, max_runtime=0.4
    )
    worker.run_once()

    assert reaped_during_run == [1]  # the lease really expired
    job = store.get(job_id)
    assert job is not None
    assert job.status == models.QUEUED and job.result is None  # late result discarded
    outcomes = [a.outcome for a in store.attempt_history(job_id)]
    assert outcomes == [models.OUTCOME_LEASE_EXPIRED]


def test_heartbeat_interval_must_leave_room_for_a_missed_beat(store: JobStore) -> None:
    with pytest.raises(ValueError, match="heartbeat_interval"):
        Worker(store, {}, lease_seconds=1.0, heartbeat_interval=0.9)


def test_max_runtime_must_be_positive(store: JobStore) -> None:
    with pytest.raises(ValueError, match="max_runtime"):
        Worker(store, {}, max_runtime=0)
