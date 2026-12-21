"""Soak test: thousands of jobs, several workers, workers killed at random, flaky
partner. Passes only if no job is lost and the partner applied each job exactly once.

Takes roughly 1-3 minutes. Raise SOAK_JOBS (env var) for a longer run.
"""

from __future__ import annotations

import os

from sqlalchemy import Engine, text

from jobqueue.mock_partner import PartnerConfig
from jobqueue.store import JobStore

from .chaos_harness import run_scenario, status_counts


def test_soak_thousands_of_jobs_with_random_worker_kills(
    clean_db: Engine, database_url: str
) -> None:
    jobs = int(os.environ.get("SOAK_JOBS", "5000"))
    result = run_scenario(
        database_url=database_url,
        engine=clean_db,
        store=JobStore(clean_db),
        partner_config=PartnerConfig(
            min_delay=0.0,
            max_delay=0.02,
            error_rate=0.1,
            rate_limit_rate=0.02,
            lost_response_rate=0.05,
            dedupe=True,
            seed=2026,
        ),
        jobs=jobs,
        workers=6,
        max_kills=20,
        kill_probability=0.15,
        timeout=600.0,
    )

    assert result.kills >= 5, f"only {result.kills} workers were killed"

    # Nothing lost, nothing stuck, nothing dead-lettered by accident.
    assert status_counts(clean_db) == {"succeeded": jobs}

    # The partner (ground truth) saw every job, and applied each exactly once.
    assert set(result.receipts) == {str(i) for i in result.job_ids}
    over_applied = {k: v for k, v in result.receipts.items() if v["applied"] != 1}
    assert over_applied == {}

    # No job was left holding a lease, and every crash was recorded as such.
    with clean_db.connect() as conn:
        leased = conn.execute(
            text("SELECT count(*) FROM jobs WHERE lease_token IS NOT NULL")
        ).scalar_one()
        expired = conn.execute(
            text("SELECT count(*) FROM job_attempts WHERE outcome = 'lease_expired'")
        ).scalar_one()
    assert leased == 0
    assert expired >= 1
