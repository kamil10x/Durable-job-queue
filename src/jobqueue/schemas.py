"""Request/response models for the HTTP API (DESIGN.md section 4)."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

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


class StatsOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    by_status: dict[str, int]
    oldest_queued_age_seconds: float | None
    active_workers: int
    succeeded_last_minute: int
