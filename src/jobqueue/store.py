"""Queue operations against PostgreSQL. Mirrors DESIGN.md sections 6, 7 and 9.

Every state change made by a worker is *fenced*: it only applies while the job is
`running` and still holds the caller's lease token. A stale worker therefore gets
`False`/`None` back and must discard its result. All time comparisons use the
database clock (`now()`), never the caller's clock.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, TypeVar, cast

from sqlalchemy import Connection, Engine, text

from . import models
from .backoff import backoff_delay

_T = TypeVar("_T")

_CLEAR_LEASE = "lease_token = NULL, locked_by = NULL, lease_expires_at = NULL"

FailOutcome = Literal["retried", "dead"]


@dataclass(frozen=True)
class JobRecord:
    id: uuid.UUID
    name: str
    payload: dict[str, Any]
    priority: int
    status: str
    run_at: datetime
    attempts: int
    max_attempts: int
    idempotency_key: str | None
    request_hash: str | None
    lease_token: uuid.UUID | None
    locked_by: str | None
    lease_expires_at: datetime | None
    result: dict[str, Any] | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class AttemptRecord:
    id: uuid.UUID
    job_id: uuid.UUID
    attempt_no: int
    worker_id: str | None
    started_at: datetime
    finished_at: datetime | None
    outcome: str | None
    error: str | None


@dataclass(frozen=True)
class EnqueueResult:
    job: JobRecord
    created: bool  # True -> 201, False -> replay (200) unless `conflict`
    conflict: bool  # idempotency key reused with a different request -> 409


@dataclass(frozen=True)
class ReapResult:
    requeued: int
    dead: int


HealthStatus = Literal["ok", "degraded", "critical"]


@dataclass(frozen=True)
class Stats:
    by_status: dict[str, int]
    ready: int  # queued and due now
    scheduled: int  # queued with a future run_at (includes retry backoff)
    oldest_ready_age_seconds: float | None
    running: int
    expired_leases: int  # running, lease lapsed, not reaped yet (should be ~0)
    dead: int
    oldest_dead_age_seconds: float | None
    succeeded_last_1m: int
    succeeded_last_5m: int
    failed_attempts_last_1m: int
    failed_attempts_last_5m: int
    active_workers: int  # heartbeat within the last 30 s
    status: HealthStatus
    reasons: list[str]


def compute_status(
    *,
    ready: int,
    active_workers: int,
    oldest_ready_age_seconds: float | None,
    dead: int,
    expired_leases: int,
    lag_threshold_seconds: float,
) -> tuple[HealthStatus, list[str]]:
    """One-word health verdict for operators (DESIGN.md section 3)."""
    critical: list[str] = []
    degraded: list[str] = []
    if ready > 0 and active_workers == 0:
        critical.append(f"{ready} job(s) are ready but no worker is active")
    if oldest_ready_age_seconds is not None and oldest_ready_age_seconds > lag_threshold_seconds:
        degraded.append(
            f"oldest ready job has waited {oldest_ready_age_seconds:.0f}s"
            f" (threshold {lag_threshold_seconds:.0f}s)"
        )
    if dead > 0:
        degraded.append(f"{dead} dead job(s) need attention")
    if expired_leases > 0:
        degraded.append(
            f"{expired_leases} running job(s) have an expired lease (waiting for reaper)"
        )
    if critical:
        return "critical", critical + degraded
    if degraded:
        return "degraded", degraded
    return "ok", []


def _record(cls: type[_T], row: Any) -> _T:
    return cls(**cast("dict[str, Any]", dict(row)))


class JobStore:
    def __init__(self, engine: Engine, rng: random.Random | None = None) -> None:
        self.engine = engine
        self._rng = rng

    # ------------------------------------------------------------------ submit

    def enqueue(
        self,
        name: str,
        payload: dict[str, Any],
        *,
        priority: int = 0,
        run_at: datetime | None = None,
        max_attempts: int = 5,
        idempotency_key: str | None = None,
        request_hash: str | None = None,
    ) -> EnqueueResult:
        """Insert a job. With a key, the unique index is the concurrency boundary:
        INSERT ... ON CONFLICT DO NOTHING, never check-then-insert."""
        params = {
            "name": name,
            "payload": json.dumps(payload),
            "priority": priority,
            "run_at": run_at,
            "max_attempts": max_attempts,
            "key": idempotency_key,
            "hash": request_hash,
        }
        with self.engine.begin() as conn:
            row = (
                conn.execute(
                    text(
                        """
                        INSERT INTO jobs
                            (name, payload, priority, run_at, max_attempts,
                            idempotency_key, request_hash)
                        VALUES
                            (:name, CAST(:payload AS jsonb), :priority,
                            COALESCE(CAST(:run_at AS timestamptz), now()),
                            :max_attempts, :key, :hash)
                        ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL
                        DO NOTHING
                        RETURNING *
                        """
                    ),
                    params,
                )
                .mappings()
                .one_or_none()
            )
            if row is not None:
                return EnqueueResult(_record(JobRecord, row), created=True, conflict=False)

            existing = (
                conn.execute(
                    text("SELECT * FROM jobs WHERE idempotency_key = :key"),
                    {"key": idempotency_key},
                )
                .mappings()
                .one()
            )
        job = _record(JobRecord, existing)
        return EnqueueResult(job, created=False, conflict=job.request_hash != request_hash)

    # ------------------------------------------------------------------- reads

    def get(self, job_id: uuid.UUID) -> JobRecord | None:
        with self.engine.connect() as conn:
            row = (
                conn.execute(text("SELECT * FROM jobs WHERE id = :id"), {"id": job_id})
                .mappings()
                .one_or_none()
            )
        return None if row is None else _record(JobRecord, row)

    def list_jobs(
        self, *, status: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[JobRecord]:
        """Newest first. Used by GET /jobs?status= so operators can find dead jobs."""
        with self.engine.connect() as conn:
            rows = (
                conn.execute(
                    text(
                        """
                        SELECT * FROM jobs
                        WHERE CAST(:status AS text) IS NULL OR status = :status
                        ORDER BY created_at DESC, id
                        LIMIT :limit OFFSET :offset
                        """
                    ),
                    {"status": status, "limit": limit, "offset": offset},
                )
                .mappings()
                .all()
            )
        return [_record(JobRecord, r) for r in rows]

    def attempt_history(self, job_id: uuid.UUID) -> list[AttemptRecord]:
        with self.engine.connect() as conn:
            rows = (
                conn.execute(
                    text(
                        "SELECT * FROM job_attempts WHERE job_id = :id"
                        " ORDER BY started_at, attempt_no, id"
                    ),
                    {"id": job_id},
                )
                .mappings()
                .all()
            )
        return [_record(AttemptRecord, r) for r in rows]

    # ------------------------------------------------------------------ worker

    def claim(self, worker_id: str, *, lease_seconds: float = 30.0) -> JobRecord | None:
        """Atomically claim the next due job (DESIGN.md 6.1). Short transaction;
        nothing is held open while the handler runs."""
        with self.engine.begin() as conn:
            row = (
                conn.execute(
                    text(
                        """
                        UPDATE jobs
                        SET status = 'running',
                            attempts = attempts + 1,
                            lease_token = :token,
                            locked_by = :worker,
                            lease_expires_at =
                                now() + make_interval(secs => CAST(:lease AS double precision)),
                            started_at = now(),
                            updated_at = now()
                        WHERE id = (
                            SELECT id FROM jobs
                            WHERE status = 'queued' AND run_at <= now()
                            ORDER BY priority DESC, run_at, id
                            FOR UPDATE SKIP LOCKED
                            LIMIT 1
                        )
                        RETURNING *
                        """
                    ),
                    {"token": uuid.uuid4(), "worker": worker_id, "lease": lease_seconds},
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                return None
            job = _record(JobRecord, row)
            conn.execute(
                text(
                    "INSERT INTO job_attempts (job_id, attempt_no, worker_id)"
                    " VALUES (:job, :n, :worker)"
                ),
                {"job": job.id, "n": job.attempts, "worker": worker_id},
            )
        return job

    def heartbeat(
        self, job_id: uuid.UUID, lease_token: uuid.UUID, *, lease_seconds: float = 30.0
    ) -> bool:
        """Extend the lease. False means the lease was lost: stop working."""
        with self.engine.begin() as conn:
            res = conn.execute(
                text(
                    """
                    UPDATE jobs
                    SET lease_expires_at =
                            now() + make_interval(secs => CAST(:lease AS double precision)),
                        updated_at = now()
                    WHERE id = :id AND status = 'running' AND lease_token = :token
                    """
                ),
                {"id": job_id, "token": lease_token, "lease": lease_seconds},
            )
        return res.rowcount == 1

    def complete(self, job_id: uuid.UUID, lease_token: uuid.UUID, result: dict[str, Any]) -> bool:
        """Fenced success. False means the worker was superseded: discard the result."""
        with self.engine.begin() as conn:
            res = conn.execute(
                text(
                    f"""
                    UPDATE jobs
                    SET status = 'succeeded',
                        result = CAST(:result AS jsonb),
                        finished_at = now(),
                        updated_at = now(),
                        {_CLEAR_LEASE}
                    WHERE id = :id AND status = 'running' AND lease_token = :token
                    """
                ),
                {"id": job_id, "token": lease_token, "result": json.dumps(result)},
            )
            if res.rowcount != 1:
                return False
            _close_attempt(conn, job_id, models.OUTCOME_SUCCEEDED, None)
        return True

    def fail(
        self,
        job_id: uuid.UUID,
        lease_token: uuid.UUID,
        error: str,
        *,
        retryable: bool = True,
        retry_after: float | None = None,
    ) -> FailOutcome | None:
        """Fenced failure. Returns "retried" (back to queued with backoff), "dead"
        (permanent error or attempts exhausted) or None if the worker was superseded."""
        with self.engine.begin() as conn:
            # The row lock also keeps a concurrent reaper from touching the job.
            row = conn.execute(
                text(
                    "SELECT attempts, max_attempts FROM jobs"
                    " WHERE id = :id AND status = 'running' AND lease_token = :token"
                    " FOR UPDATE"
                ),
                {"id": job_id, "token": lease_token},
            ).one_or_none()
            if row is None:
                return None
            attempts, max_attempts = row
            outcome = models.OUTCOME_RETRYABLE if retryable else models.OUTCOME_PERMANENT
            _close_attempt(conn, job_id, outcome, error)
            dead = (not retryable) or attempts >= max_attempts
            delay = 0.0 if dead else backoff_delay(attempts, retry_after=retry_after, rng=self._rng)
            _release(conn, job_id, dead=dead, error=error, delay=delay)
        return "dead" if dead else "retried"

    # ------------------------------------------------------------ recovery/ops

    def reap(self, *, limit: int = 100) -> ReapResult:
        """Recover jobs whose lease expired (DESIGN.md 6.3). Safe to run from every
        worker at once: SKIP LOCKED makes concurrent reapers take disjoint rows.
        A crash consumes an attempt."""
        requeued = dead = 0
        with self.engine.begin() as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT id, attempts, max_attempts FROM jobs
                    WHERE status = 'running' AND lease_expires_at < now()
                    ORDER BY lease_expires_at
                    FOR UPDATE SKIP LOCKED
                    LIMIT :limit
                    """
                ),
                {"limit": limit},
            ).all()
            for job_id, attempts, max_attempts in rows:
                error = "lease expired"
                _close_attempt(conn, job_id, models.OUTCOME_LEASE_EXPIRED, error)
                if attempts >= max_attempts:
                    _release(conn, job_id, dead=True, error=error, delay=0.0)
                    dead += 1
                else:
                    delay = backoff_delay(attempts, rng=self._rng)
                    _release(conn, job_id, dead=False, error=error, delay=delay)
                    requeued += 1
        return ReapResult(requeued=requeued, dead=dead)

    def retry_dead(self, job_id: uuid.UUID) -> JobRecord | None:
        """Operator retry (DESIGN.md 4.4): only `dead` jobs; attempts reset to 0,
        attempt history is kept."""
        with self.engine.begin() as conn:
            row = (
                conn.execute(
                    text(
                        """
                        UPDATE jobs
                        SET status = 'queued', attempts = 0, run_at = now(),
                            finished_at = NULL, updated_at = now()
                        WHERE id = :id AND status = 'dead'
                        RETURNING *
                        """
                    ),
                    {"id": job_id},
                )
                .mappings()
                .one_or_none()
            )
        return None if row is None else _record(JobRecord, row)

    def worker_heartbeat(self, worker_id: str, current_job_id: uuid.UUID | None) -> None:
        """Record that a worker is alive (DESIGN.md 5.4). Upsert on the workers table."""
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO workers (id, current_job_id) VALUES (:id, :job)
                    ON CONFLICT (id) DO UPDATE
                    SET last_heartbeat_at = now(), current_job_id = :job
                    """
                ),
                {"id": worker_id, "job": current_job_id},
            )

    def stats(self, *, lag_threshold_seconds: float = 60.0) -> Stats:
        """Operator view for GET /stats. Read-only, uses the database clock.

        The failed-attempt outcome names below must match models.OUTCOME_*.
        """
        with self.engine.connect() as conn:
            counts: dict[str, int] = {
                str(status): int(n)
                for status, n in conn.execute(
                    text("SELECT status, count(*) FROM jobs GROUP BY status")
                ).all()
            }
            q = (
                conn.execute(
                    text(
                        """
                        SELECT
                          count(*) FILTER (WHERE status = 'queued' AND run_at <= now()) AS ready,
                          count(*) FILTER (WHERE status = 'queued' AND run_at > now()) AS scheduled,
                          EXTRACT(EPOCH FROM now() - min(run_at)
                            FILTER (WHERE status = 'queued' AND run_at <= now())) AS oldest_ready,
                          count(*) FILTER (WHERE status = 'running') AS running,
                          count(*) FILTER (
                            WHERE status = 'running' AND lease_expires_at < now()) AS expired,
                          count(*) FILTER (WHERE status = 'dead') AS dead,
                          EXTRACT(EPOCH FROM now() - min(finished_at)
                            FILTER (WHERE status = 'dead')) AS oldest_dead
                        FROM jobs
                        WHERE status IN ('queued', 'running', 'dead')
                        """
                    )
                )
                .mappings()
                .one()
            )
            t = (
                conn.execute(
                    text(
                        """
                        SELECT
                          count(*) FILTER (
                            WHERE outcome = 'succeeded'
                              AND finished_at > now() - interval '1 minute') AS ok_1m,
                          count(*) FILTER (WHERE outcome = 'succeeded') AS ok_5m,
                          count(*) FILTER (
                            WHERE outcome IN
                                ('retryable_failure', 'permanent_failure', 'lease_expired')
                              AND finished_at > now() - interval '1 minute') AS bad_1m,
                          count(*) FILTER (
                                WHERE outcome IN (
                                    'retryable_failure',
                                    'permanent_failure',
                                    'lease_expired'
                                )
                            ) AS bad_5m
                        FROM job_attempts
                        WHERE finished_at > now() - interval '5 minutes'
                        """
                    )
                )
                .mappings()
                .one()
            )
            workers = conn.execute(
                text(
                    "SELECT count(*) FROM workers"
                    " WHERE last_heartbeat_at > now() - interval '30 seconds'"
                )
            ).scalar_one()

        oldest_ready = None if q["oldest_ready"] is None else float(q["oldest_ready"])
        oldest_dead = None if q["oldest_dead"] is None else float(q["oldest_dead"])
        status, reasons = compute_status(
            ready=int(q["ready"]),
            active_workers=int(workers),
            oldest_ready_age_seconds=oldest_ready,
            dead=int(q["dead"]),
            expired_leases=int(q["expired"]),
            lag_threshold_seconds=lag_threshold_seconds,
        )
        return Stats(
            by_status={s: int(counts.get(s, 0)) for s in models.STATUSES},
            ready=int(q["ready"]),
            scheduled=int(q["scheduled"]),
            oldest_ready_age_seconds=oldest_ready,
            running=int(q["running"]),
            expired_leases=int(q["expired"]),
            dead=int(q["dead"]),
            oldest_dead_age_seconds=oldest_dead,
            succeeded_last_1m=int(t["ok_1m"]),
            succeeded_last_5m=int(t["ok_5m"]),
            failed_attempts_last_1m=int(t["bad_1m"]),
            failed_attempts_last_5m=int(t["bad_5m"]),
            active_workers=int(workers),
            status=status,
            reasons=reasons,
        )


def _close_attempt(conn: Connection, job_id: uuid.UUID, outcome: str, error: str | None) -> None:
    """Finish the job's single open attempt row."""
    conn.execute(
        text(
            """
            UPDATE job_attempts
            SET finished_at = now(), outcome = :outcome, error = :error
            WHERE id = (
                SELECT id FROM job_attempts
                WHERE job_id = :id AND finished_at IS NULL
                ORDER BY started_at DESC, attempt_no DESC
                LIMIT 1
            )
            """
        ),
        {"id": job_id, "outcome": outcome, "error": error},
    )


def _release(conn: Connection, job_id: uuid.UUID, *, dead: bool, error: str, delay: float) -> None:
    """Drop the lease and move a job to `dead` or back to `queued`."""
    if dead:
        sql = f"""
            UPDATE jobs SET status = 'dead', finished_at = now(), last_error = :error,
                updated_at = now(), {_CLEAR_LEASE}
            WHERE id = :id
            """
    else:
        sql = f"""
            UPDATE jobs SET status = 'queued',
                run_at = now() + make_interval(secs => CAST(:delay AS double precision)),
                last_error = :error, updated_at = now(), {_CLEAR_LEASE}
            WHERE id = :id
            """
    conn.execute(text(sql), {"id": job_id, "error": error, "delay": delay})
