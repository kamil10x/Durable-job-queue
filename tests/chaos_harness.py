"""Shared harness for the chaos and soak tests (not collected by pytest).

What runs for real: Postgres (the test container), worker subprocesses
(`python -m jobqueue.run_worker`), and an HTTP mock partner on a local port.
The partner lives in the test process, so it keeps its receipts while workers die.

Test-only shortcut: the loop sets run_at = now() for retrying jobs so we do not wait
through real backoff (backoff itself is covered in test_backoff.py / test_store.py).
"""

from __future__ import annotations

import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

import pytest
import uvicorn
from sqlalchemy import Engine, text

from jobqueue.mock_partner import PartnerConfig, PartnerState, create_app
from jobqueue.store import JobStore


class PartnerServer:
    """Mock partner served over real HTTP in a background thread."""

    def __init__(self, config: PartnerConfig) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port: int = s.getsockname()[1]
        self.app = create_app(config)
        self.server = uvicorn.Server(
            uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        )
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self.thread.start()
        deadline = time.monotonic() + 10
        while not self.server.started:
            if time.monotonic() > deadline:
                raise RuntimeError("mock partner did not start")
            time.sleep(0.05)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)

    def receipts(self) -> dict[str, dict[str, Any]]:
        state: PartnerState = self.app.state.partner
        return state.snapshot()


def _spawn_worker(database_url: str, partner_url: str) -> subprocess.Popen[bytes]:
    env = {
        **os.environ,
        "DATABASE_URL": database_url,
        "PARTNER_URL": partner_url,
        "PARTNER_TIMEOUT_SECONDS": "2",
        "WORKER_LEASE_SECONDS": "2",  # short, so a killed worker's job is recovered fast
        "WORKER_POLL_INTERVAL": "0.1",
        "WORKER_REAP_INTERVAL": "0.5",
    }
    return subprocess.Popen(
        [sys.executable, "-m", "jobqueue.run_worker"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


@dataclass
class Result:
    job_ids: list[uuid.UUID]
    kills: int
    receipts: dict[str, dict[str, Any]]


def _pid_of(worker_id: str) -> int:
    """Worker ids look like host-PID-random. This is the REAL process id.

    Popen.pid is not enough on Windows: .venv\\Scripts\\python.exe is a launcher that
    starts the real interpreter as a child, so the two PIDs differ.
    """
    return int(worker_id.rsplit("-", 2)[-2])


def _hard_kill(pid: int) -> bool:
    """SIGKILL on Linux/macOS, TerminateProcess on Windows. True if the signal was sent."""
    try:
        os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))
    except OSError:
        return False
    return True


def _kill_everything(engine: Engine, procs: list[subprocess.Popen[bytes]]) -> None:
    """Cleanup: no worker may outlive the test (they would spin against a dead database)."""
    try:
        with engine.connect() as conn:
            ids = [
                row[0]
                for row in conn.execute(
                    text(
                        "SELECT id FROM workers"
                        " WHERE last_heartbeat_at > now() - interval '5 seconds'"
                    )
                ).all()
            ]
    except Exception:
        ids = []
    for worker_id in ids:
        _hard_kill(_pid_of(worker_id))
    for p in procs:
        p.kill()
        p.wait(timeout=5)


def run_scenario(
    *,
    database_url: str,
    engine: Engine,
    store: JobStore,
    partner_config: PartnerConfig,
    jobs: int,
    workers: int,
    max_kills: int,
    kill_probability: float = 0.4,
    timeout: float = 120.0,
) -> Result:
    partner = PartnerServer(partner_config)
    partner.start()
    rng = random.Random(7)
    procs: list[subprocess.Popen[bytes]] = []
    kills = 0
    try:
        job_ids = [
            store.enqueue("partner_call", {"n": i}, max_attempts=20).job.id for i in range(jobs)
        ]

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            # Keep `workers` processes alive: start them, and replace any that died.
            procs = [p for p in procs if p.poll() is None]
            while len(procs) < workers:
                procs.append(_spawn_worker(database_url, partner.url))

            with engine.begin() as conn:
                # Skip real backoff waits (test-only accelerator).
                conn.execute(
                    text(
                        "UPDATE jobs SET run_at = now() WHERE status = 'queued' AND run_at > now()"
                    )
                )
                open_jobs = conn.execute(
                    text("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')")
                ).scalar_one()
                holders = [
                    row[0]
                    for row in conn.execute(
                        text("SELECT locked_by FROM jobs WHERE status = 'running'")
                    ).all()
                ]
            if open_jobs == 0:
                break

            # Kill a worker that is holding a job RIGHT NOW (mid-execution).
            if (
                kills < max_kills
                and holders
                and (kills == 0 or rng.random() < kill_probability)
                and _hard_kill(_pid_of(rng.choice(holders)))
            ):
                kills += 1
        else:
            with engine.connect() as conn:
                counts = conn.execute(
                    text("SELECT status, count(*) FROM jobs GROUP BY status")
                ).all()
            alive = sum(p.poll() is None for p in procs)
            pytest.fail(
                f"jobs did not finish in {timeout}s: {dict(counts)}; launchers alive: {alive}"
            )

        return Result(job_ids=job_ids, kills=kills, receipts=partner.receipts())
    finally:
        _kill_everything(engine, procs)
        partner.stop()


def status_counts(engine: Engine) -> dict[str, int]:
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT status, count(*) FROM jobs GROUP BY status")).all()
    return {status: int(n) for status, n in rows}
