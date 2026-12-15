import uuid

import pytest
from alembic import command
from sqlalchemy import Engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from jobqueue.models import DEAD, QUEUED, RUNNING, Job
from tests.conftest import _alembic_config


def _job(**kw: object) -> Job:
    return Job(name="partner.call", payload={"a": 1}, **kw)


def test_defaults(session: Session) -> None:
    job = _job()
    session.add(job)
    session.commit()
    session.refresh(job)
    assert job.status == QUEUED
    assert (job.priority, job.attempts, job.max_attempts) == (0, 0, 5)
    assert job.lease_token is None


def test_unique_idempotency_key(session: Session) -> None:
    session.add(_job(idempotency_key="k1"))
    session.commit()
    session.add(_job(idempotency_key="k1"))
    with pytest.raises(IntegrityError):
        session.commit()


def test_null_idempotency_keys_do_not_collide(session: Session) -> None:
    session.add_all([_job(), _job()])
    session.commit()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"status": "bogus"},
        {"attempts": 6},  # > max_attempts (5)
        {"attempts": -1},
        {"max_attempts": 0},
        {"max_attempts": 21},
        {"priority": 101},
        {"priority": -101},
        {"idempotency_key": ""},
        {"idempotency_key": "x" * 201},
        {"status": RUNNING},  # running without lease fields
    ],
)
def test_check_constraints_reject(session: Session, kwargs: dict[str, object]) -> None:
    session.add(_job(**kwargs))
    with pytest.raises(IntegrityError):
        session.commit()


def test_running_with_full_lease_is_allowed(session: Session) -> None:
    session.add(
        _job(
            status=RUNNING,
            attempts=1,
            lease_token=uuid.uuid4(),
            locked_by="w1",
            lease_expires_at=text("now() + interval '30 seconds'"),
        )
    )
    session.commit()


def test_dead_is_valid_status(session: Session) -> None:
    session.add(_job(status=DEAD, attempts=5))
    session.commit()


def test_attempt_numbers_may_repeat_after_manual_retry(clean_db: Engine) -> None:
    """Manual retry resets attempts to 0 but keeps history, so attempt_no 1 recurs."""
    with clean_db.begin() as conn:
        job_id = conn.execute(
            text("INSERT INTO jobs (name) VALUES ('x') RETURNING id")
        ).scalar_one()
        for _ in range(2):
            conn.execute(
                text("INSERT INTO job_attempts (job_id, attempt_no) VALUES (:j, 1)"),
                {"j": job_id},
            )


def test_indexes_exist_and_are_partial(clean_db: Engine) -> None:
    with clean_db.connect() as conn:
        rows = conn.execute(
            text("SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'jobs'")
        ).all()
    defs = {name: d for name, d in rows}
    assert "UNIQUE" in defs["uq_jobs_idempotency_key"]
    assert "idempotency_key IS NOT NULL" in defs["uq_jobs_idempotency_key"]
    assert "priority DESC" in defs["ix_jobs_claimable"]
    assert "queued" in defs["ix_jobs_claimable"]
    assert "running" in defs["ix_jobs_lease_expiry"]
    assert "ix_jobs_status_finished_at" in defs


def test_migration_downgrade_upgrade_roundtrip(engine: Engine, database_url: str) -> None:
    cfg = _alembic_config(database_url)
    command.downgrade(cfg, "base")
    with engine.connect() as conn:
        left = conn.execute(
            text(
                "SELECT count(*) FROM pg_tables"
                " WHERE tablename IN ('jobs','job_attempts','workers')"
            )
        ).scalar_one()
    assert left == 0
    command.upgrade(cfg, "head")


def test_models_match_migration(engine: Engine, database_url: str) -> None:
    """Fails if models.py and the migration drift apart."""
    command.check(_alembic_config(database_url))
