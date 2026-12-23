"""API: the 64 KB payload limit and the /stats response shape."""

from __future__ import annotations

import random
from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from jobqueue.api import MAX_PAYLOAD_BYTES, router
from jobqueue.store import JobStore


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


@pytest.fixture
def client(store: JobStore) -> Iterator[TestClient]:
    app = FastAPI()
    app.include_router(router)
    app.state.store = store
    with TestClient(app) as c:
        yield c


def _payload_of_size(total_bytes: int) -> dict[str, str]:
    """A payload whose compact JSON, {"b":"xxx..."}, is exactly `total_bytes` long."""
    return {"b": "x" * (total_bytes - 8)}


def test_payload_exactly_at_the_limit_is_accepted(client: TestClient) -> None:
    res = client.post(
        "/jobs", json={"name": "send", "payload": _payload_of_size(MAX_PAYLOAD_BYTES)}
    )
    assert res.status_code == 201


def test_payload_over_the_limit_is_413_and_creates_no_job(client: TestClient) -> None:
    body = {"name": "send", "payload": _payload_of_size(MAX_PAYLOAD_BYTES + 1)}
    assert client.post("/jobs", json=body).status_code == 413
    assert client.get("/jobs").json() == []


def test_stats_endpoint_shape_and_verdict(client: TestClient) -> None:
    client.post("/jobs", json={"name": "send"})
    body = client.get("/stats").json()
    assert set(body) == {
        "status",
        "reasons",
        "jobs_by_status",
        "queue",
        "running",
        "dead",
        "throughput",
        "workers",
    }
    assert body["jobs_by_status"] == {"queued": 1, "running": 0, "succeeded": 0, "dead": 0}
    assert body["queue"]["ready"] == 1 and body["queue"]["scheduled"] == 0
    assert body["workers"]["active"] == 0
    assert body["status"] == "critical"  # a ready job and nobody to run it
    assert any("no worker" in r for r in body["reasons"])
