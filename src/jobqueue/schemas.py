"""Request/response models for the HTTP API (DESIGN.md section 3)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=0, ge=-100, le=100)
    run_at: datetime | None = None
    max_attempts: int = Field(default=5, ge=1, le=20)

    @field_validator("run_at")
    @classmethod
    def _require_timezone(cls, value: datetime | None) -> datetime | None:
        """A naive time is ambiguous, so reject it; store everything in UTC."""
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("run_at must include a timezone, e.g. 2026-12-20T10:00:00Z")
        return value.astimezone(UTC)


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    payload: dict[str, Any]
    priority: int
    status: str
    run_at: datetime
    attempts: int
    max_attempts: int
    idempotency_key: str | None
    result: dict[str, Any] | None
    last_error: str | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class AttemptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    attempt_no: int
    worker_id: str | None
    started_at: datetime
    finished_at: datetime | None
    outcome: str | None
    error: str | None


class JobDetail(JobOut):
    attempt_history: list[AttemptOut]


class QueueStats(BaseModel):
    ready: int  # queued and due now
    scheduled: int  # queued with a future run_at (includes jobs waiting out a retry backoff)
    oldest_ready_age_seconds: float | None  # the key lag indicator


class RunningStats(BaseModel):
    count: int
    expired_leases: int  # running jobs whose lease lapsed and are not reaped yet (should be ~0)


class DeadStats(BaseModel):
    count: int
    oldest_age_seconds: float | None


class ThroughputStats(BaseModel):
    succeeded_last_1m: int
    succeeded_last_5m: int
    failed_attempts_last_1m: int  # retryable + permanent failures + lost leases
    failed_attempts_last_5m: int


class WorkerStats(BaseModel):
    active: int  # heartbeat within the last 30 seconds


class StatsOut(BaseModel):
    status: Literal["ok", "degraded", "critical"]
    reasons: list[str]
    jobs_by_status: dict[str, int]
    queue: QueueStats
    running: RunningStats
    dead: DeadStats
    throughput: ThroughputStats
    workers: WorkerStats
