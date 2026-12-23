"""Worker loop. Mirrors DESIGN.md sections 5 and 7.

One worker = one loop: claim -> run handler (with a background heartbeat) -> complete
or fail. Every state change is fenced by the lease token inside JobStore, so even if
this worker is paused, reaped and replaced, it cannot overwrite the new owner's result.

`max_runtime` bounds how long a job may keep its lease: after it, the heartbeat stops,
the lease expires and the reaper gives the job to someone else. The hung handler itself
is not killed (Python cannot safely do that), so the worker running it stays busy until
the handler returns; restart such a worker.
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

from .store import JobRecord, JobStore

log = logging.getLogger(__name__)

Handler = Callable[[JobRecord], dict[str, Any]]


class RetryableError(Exception):
    """Temporary problem (timeout, 5xx, 429). The job is retried with backoff."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class PermanentError(Exception):
    """Retrying cannot help (bad payload, 4xx). The job goes straight to dead."""


class Worker:
    def __init__(
        self,
        store: JobStore,
        handlers: dict[str, Handler],
        *,
        worker_id: str | None = None,
        lease_seconds: float = 30.0,
        heartbeat_interval: float | None = None,
        max_runtime: float | None = None,
        poll_interval: float = 1.0,
        reap_interval: float = 10.0,
    ) -> None:
        self.store = store
        self.handlers = handlers
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.lease_seconds = lease_seconds
        # Beat well inside the lease so one missed beat does not lose the job.
        self.heartbeat_interval = (
            heartbeat_interval if heartbeat_interval is not None else lease_seconds / 3
        )
        if self.heartbeat_interval * 2 > lease_seconds:
            raise ValueError(
                "heartbeat_interval must be at most half of lease_seconds,"
                " otherwise a single missed beat loses the job"
            )
        if max_runtime is not None and max_runtime <= 0:
            raise ValueError("max_runtime must be positive")
        self.max_runtime = max_runtime
        self.poll_interval = poll_interval
        self.reap_interval = reap_interval

    # ------------------------------------------------------------------ loop

    def run_forever(self, stop: threading.Event) -> None:
        """Poll until `stop` is set. A database blip is logged and retried, never fatal."""
        next_reap = 0.0
        while not stop.is_set():
            try:
                self.store.worker_heartbeat(self.worker_id, None)
                if time.monotonic() >= next_reap:
                    self.store.reap()
                    next_reap = time.monotonic() + self.reap_interval
                if self.run_once():
                    continue  # busy: look for more work immediately
            except Exception:
                log.exception("worker loop error; retrying")
            stop.wait(self.poll_interval)

    def run_once(self) -> bool:
        """Claim and process at most one job. Returns False if nothing was due."""
        job = self.store.claim(self.worker_id, lease_seconds=self.lease_seconds)
        if job is None:
            return False
        self._execute(job)
        return True

    # ------------------------------------------------------------- execution

    def _execute(self, job: JobRecord) -> None:
        token = job.lease_token
        if token is None:
            raise RuntimeError("claimed job has no lease token")

        handler = self.handlers.get(job.name)
        if handler is None:
            self.store.fail(job.id, token, f"no handler for job type {job.name!r}", retryable=False)
            return

        stop_beat = threading.Event()
        beat = threading.Thread(
            target=self._heartbeat_loop, args=(job.id, token, stop_beat), daemon=True
        )
        beat.start()

        error: Exception | None = None
        result: dict[str, Any] = {}
        try:
            result = handler(job)
        except Exception as exc:
            error = exc
        finally:
            stop_beat.set()
            beat.join()

        if error is None:
            if not self.store.complete(job.id, token, result):
                log.warning("job %s: lease lost, discarding result", job.id)
        elif isinstance(error, PermanentError):
            self.store.fail(job.id, token, str(error), retryable=False)
        elif isinstance(error, RetryableError):
            self.store.fail(job.id, token, str(error), retry_after=error.retry_after)
        else:  # unknown bug or crash inside the handler: treat as temporary
            log.exception("job %s: handler raised", job.id, exc_info=error)
            self.store.fail(job.id, token, f"{type(error).__name__}: {error}")

    def _heartbeat_loop(self, job_id: uuid.UUID, token: uuid.UUID, stop: threading.Event) -> None:
        started = time.monotonic()
        while not stop.wait(self.heartbeat_interval):
            if self.max_runtime is not None and time.monotonic() - started >= self.max_runtime:
                log.warning(
                    "job %s exceeded max_runtime (%.0fs); no longer extending its lease",
                    job_id,
                    self.max_runtime,
                )
                return  # the lease will expire and the reaper will requeue the job
            try:
                if not self.store.heartbeat(job_id, token, lease_seconds=self.lease_seconds):
                    log.warning("job %s: lease lost during execution", job_id)
                    return
                self.store.worker_heartbeat(self.worker_id, job_id)
            except Exception:
                log.exception("heartbeat failed; will try again")
