"""run_forever: processes jobs, reports liveness, and shuts down without losing a job."""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
from sqlalchemy import Engine

from jobqueue import models
from jobqueue.handlers import HANDLERS
from jobqueue.store import JobRecord, JobStore
from jobqueue.worker import Worker


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def _wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return False


def test_run_forever_processes_jobs_and_reports_liveness(store: JobStore) -> None:
    job_id = store.enqueue("echo", {"hello": "world"}).job.id
    worker = Worker(store, HANDLERS, poll_interval=0.05)
    stop = threading.Event()
    thread = threading.Thread(target=worker.run_forever, args=(stop,))
    thread.start()
    try:

        def finished() -> bool:
            job = store.get(job_id)
            return job is not None and job.status == models.SUCCEEDED

        assert _wait_until(finished)
        assert _wait_until(lambda: store.stats().active_workers == 1)
    finally:
        stop.set()
        thread.join(timeout=5)
    assert not thread.is_alive()
    done = store.get(job_id)
    assert done is not None and done.result == {"echo": {"hello": "world"}}


def test_shutdown_lets_the_running_job_finish(store: JobStore) -> None:
    started = threading.Event()

    def slow(job: JobRecord) -> dict[str, Any]:
        started.set()
        time.sleep(0.5)
        return {"done": True}

    job_id = store.enqueue("slow", {}).job.id
    worker = Worker(store, {"slow": slow}, poll_interval=0.05)
    stop = threading.Event()
    thread = threading.Thread(target=worker.run_forever, args=(stop,))
    thread.start()

    assert started.wait(5)
    stop.set()  # like SIGTERM arriving mid-job
    thread.join(timeout=5)

    assert not thread.is_alive()
    job = store.get(job_id)
    assert job is not None and job.status == models.SUCCEEDED  # finished, not abandoned
