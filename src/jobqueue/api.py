"""HTTP routes. Thin on purpose: validate, call JobStore, shape the response.

All queue rules live in store.py. The store is found on `app.state.store`, so the
tests (and main.py) decide which database it talks to.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response

from .schemas import (
    AttemptOut,
    DeadStats,
    JobCreate,
    JobDetail,
    JobOut,
    QueueStats,
    RunningStats,
    StatsOut,
    ThroughputStats,
    WorkerStats,
)
from .store import JobStore

MAX_PAYLOAD_BYTES = 64 * 1024  # DESIGN.md section 3

router = APIRouter()


def get_store(request: Request) -> JobStore:
    store: JobStore = request.app.state.store
    return store


StoreDep = Annotated[JobStore, Depends(get_store)]


def request_hash(body: JobCreate) -> str:
    """Fingerprint of what the client asked for. Same key + same hash = a retry;
    same key + different hash = a client bug (409)."""
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def payload_size_bytes(payload: dict[str, Any]) -> int:
    """Size of the payload as compact UTF-8 JSON (what we store, give or take whitespace)."""
    return len(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode())


@router.post("/jobs", response_model=JobOut, status_code=201)
def submit_job(
    body: JobCreate,
    response: Response,
    request: Request,
    store: StoreDep,
    idempotency_key: Annotated[
        str | None, Header(alias="Idempotency-Key", min_length=1, max_length=200)
    ] = None,
) -> JobOut:
    job_types: set[str] | None = getattr(request.app.state, "job_types", None)
    if job_types is not None and body.name not in job_types:
        raise HTTPException(422, f"unknown job type {body.name!r}")
    if payload_size_bytes(body.payload) > MAX_PAYLOAD_BYTES:
        raise HTTPException(413, f"payload is larger than {MAX_PAYLOAD_BYTES} bytes")

    result = store.enqueue(
        body.name,
        body.payload,
        priority=body.priority,
        run_at=body.run_at,
        max_attempts=body.max_attempts,
        idempotency_key=idempotency_key,
        request_hash=request_hash(body),
    )
    if result.conflict:
        raise HTTPException(409, "Idempotency-Key was already used with a different request")
    if not result.created:
        response.status_code = 200  # a replay of the original submission
    return JobOut.model_validate(result.job)


@router.get("/jobs", response_model=list[JobOut])
def list_jobs(
    store: StoreDep,
    status: Annotated[Literal["queued", "running", "succeeded", "dead"] | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[JobOut]:
    jobs = store.list_jobs(status=status, limit=limit, offset=offset)
    return [JobOut.model_validate(j) for j in jobs]


@router.get("/jobs/{job_id}", response_model=JobDetail)
def get_job(job_id: uuid.UUID, store: StoreDep) -> JobDetail:
    job = store.get(job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    history = [AttemptOut.model_validate(a) for a in store.attempt_history(job_id)]
    return JobDetail(**JobOut.model_validate(job).model_dump(), attempt_history=history)


@router.post("/jobs/{job_id}/retry", response_model=JobOut)
def retry_job(job_id: uuid.UUID, store: StoreDep) -> JobOut:
    """Operator action: only dead jobs can be retried."""
    revived = store.retry_dead(job_id)
    if revived is None:
        if store.get(job_id) is None:
            raise HTTPException(404, "job not found")
        raise HTTPException(409, "only jobs in the dead state can be retried")
    return JobOut.model_validate(revived)


@router.get("/stats", response_model=StatsOut)
def get_stats(store: StoreDep) -> StatsOut:
    s = store.stats()
    return StatsOut(
        status=s.status,
        reasons=s.reasons,
        jobs_by_status=s.by_status,
        queue=QueueStats(
            ready=s.ready,
            scheduled=s.scheduled,
            oldest_ready_age_seconds=s.oldest_ready_age_seconds,
        ),
        running=RunningStats(count=s.running, expired_leases=s.expired_leases),
        dead=DeadStats(count=s.dead, oldest_age_seconds=s.oldest_dead_age_seconds),
        throughput=ThroughputStats(
            succeeded_last_1m=s.succeeded_last_1m,
            succeeded_last_5m=s.succeeded_last_5m,
            failed_attempts_last_1m=s.failed_attempts_last_1m,
            failed_attempts_last_5m=s.failed_attempts_last_5m,
        ),
        workers=WorkerStats(active=s.active_workers),
    )
