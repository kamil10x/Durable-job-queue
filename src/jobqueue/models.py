"""SQLAlchemy models. Mirrors DESIGN.md section 5.

Status values, constraints and indexes here are the single source of truth for the
Alembic migration (migrations/versions/0001_initial_schema.py must stay in sync).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    SmallInteger,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

QUEUED = "queued"
RUNNING = "running"
SUCCEEDED = "succeeded"
DEAD = "dead"
STATUSES = (QUEUED, RUNNING, SUCCEEDED, DEAD)

# job_attempts.outcome values (DESIGN.md 5.3 names lease_expired; others are ours).
OUTCOME_SUCCEEDED = "succeeded"
OUTCOME_RETRYABLE = "retryable_failure"
OUTCOME_PERMANENT = "permanent_failure"
OUTCOME_LEASE_EXPIRED = "lease_expired"


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "pk": "pk_%(table_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
        }
    )


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    priority: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default="0")
    status: Mapped[str] = mapped_column(Text, nullable=False, server_default=QUEUED)
    run_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default="5")

    idempotency_key: Mapped[str | None] = mapped_column(Text, nullable=True)
    request_hash: Mapped[str | None] = mapped_column(Text, nullable=True)

    lease_token: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    locked_by: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        CheckConstraint(
            "status IN ('queued','running','succeeded','dead')", name="ck_jobs_status_valid"
        ),
        CheckConstraint(
            "attempts >= 0 AND attempts <= max_attempts", name="ck_jobs_attempts_range"
        ),
        CheckConstraint("max_attempts BETWEEN 1 AND 20", name="ck_jobs_max_attempts_range"),
        CheckConstraint("priority BETWEEN -100 AND 100", name="ck_jobs_priority_range"),
        CheckConstraint(
            "idempotency_key IS NULL OR char_length(idempotency_key) BETWEEN 1 AND 200",
            name="ck_jobs_idempotency_key_length",
        ),
        CheckConstraint(
            "status <> 'running' OR (lease_token IS NOT NULL AND locked_by IS NOT NULL"
            " AND lease_expires_at IS NOT NULL)",
            name="ck_jobs_running_has_lease",
        ),
    )


# Submission dedupe. Concurrency boundary for POST /jobs, so inserts must use
# ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING.
Index(
    "uq_jobs_idempotency_key",
    Job.idempotency_key,
    unique=True,
    postgresql_where=text("idempotency_key IS NOT NULL"),
)

# Claim query: ORDER BY priority DESC, run_at, id over queued jobs.
Index(
    "ix_jobs_claimable",
    Job.priority.desc(),
    Job.run_at,
    Job.id,
    postgresql_where=text("status = 'queued'"),
)

# Reaper: running jobs whose lease expired.
Index(
    "ix_jobs_lease_expiry",
    Job.lease_expires_at,
    postgresql_where=text("status = 'running'"),
)

# Stats / throughput.
Index("ix_jobs_status_finished_at", Job.status, Job.finished_at)


class JobAttempt(Base):
    """Append-only attempt history (DESIGN.md 5.3).

    attempt_no is NOT unique per job: manual retry resets jobs.attempts to 0 while
    keeping history (DESIGN.md 4.4), so numbers repeat across retry rounds.
    """

    __tablename__ = "job_attempts"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="RESTRICT"), nullable=False
    )
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    worker_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    outcome: Mapped[str | None] = mapped_column(Text, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        CheckConstraint("attempt_no >= 1", name="ck_job_attempts_attempt_no_positive"),
        # GET /jobs/{id} attempt_history lookup.
        Index("ix_job_attempts_job_id", "job_id", "started_at"),
    )


class Worker(Base):
    """Worker liveness (DESIGN.md 5.4). Active = heartbeat within 30s."""

    __tablename__ = "workers"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_heartbeat_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    current_job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
