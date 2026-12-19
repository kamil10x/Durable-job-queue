"""HTTP contract tests: status codes, idempotency, validation, operator endpoints."""

from __future__ import annotations

import random
import uuid
from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from jobqueue.api import router
from jobqueue.store import JobStore


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


@pytest.fixture
def app(store: JobStore) -> FastAPI:
    application = FastAPI()
    application.include_router(router)
    application.state.store = store
    return application


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as c:
        yield c


# ------------------------------------------------------------------ POST /jobs


def test_submit_returns_201_and_job(client: TestClient) -> None:
    res = client.post("/jobs", json={"name": "send", "payload": {"a": 1}, "priority": 3})
    assert res.status_code == 201
    body = res.json()
    assert body["status"] == "queued" and body["priority"] == 3 and body["payload"] == {"a": 1}
    assert "lease_token" not in body  # internal field never leaks


def test_same_key_same_body_replays_with_200(client: TestClient) -> None:
    headers = {"Idempotency-Key": "abc"}
    first = client.post("/jobs", json={"name": "send", "payload": {"a": 1}}, headers=headers)
    second = client.post("/jobs", json={"name": "send", "payload": {"a": 1}}, headers=headers)
    assert first.status_code == 201 and second.status_code == 200
    assert first.json()["id"] == second.json()["id"]


def test_same_key_different_body_is_409(client: TestClient) -> None:
    headers = {"Idempotency-Key": "abc"}
    client.post("/jobs", json={"name": "send", "payload": {"a": 1}}, headers=headers)
    res = client.post("/jobs", json={"name": "send", "payload": {"a": 2}}, headers=headers)
    assert res.status_code == 409


def test_without_key_every_post_is_a_new_job(client: TestClient) -> None:
    a = client.post("/jobs", json={"name": "send"})
    b = client.post("/jobs", json={"name": "send"})
    assert a.json()["id"] != b.json()["id"]


@pytest.mark.parametrize(
    "body",
    [
        {"name": ""},
        {"name": "send", "priority": 1000},
        {"name": "send", "max_attempts": 0},
        {"name": "send", "run_at": "2026-12-20T10:00:00"},  # no timezone
        {"payload": {}},  # missing name
    ],
)
def test_invalid_bodies_are_rejected(client: TestClient, body: dict[str, object]) -> None:
    assert client.post("/jobs", json=body).status_code == 422


def test_unknown_job_type_rejected_when_registry_is_set(app: FastAPI, client: TestClient) -> None:
    app.state.job_types = {"partner_call"}
    assert client.post("/jobs", json={"name": "nope"}).status_code == 422
    assert client.post("/jobs", json={"name": "partner_call"}).status_code == 201


def test_run_at_in_future_is_accepted(client: TestClient) -> None:
    res = client.post("/jobs", json={"name": "send", "run_at": "2099-01-01T00:00:00Z"})
    assert res.status_code == 201
    assert res.json()["run_at"].startswith("2099-01-01")


# ------------------------------------------------------------- GET /jobs/{id}


def test_get_job_includes_attempt_history(client: TestClient, store: JobStore) -> None:
    job_id = client.post("/jobs", json={"name": "send"}).json()["id"]
    assert client.get(f"/jobs/{job_id}").json()["attempt_history"] == []
    store.claim("w1")
    history = client.get(f"/jobs/{job_id}").json()["attempt_history"]
    assert len(history) == 1 and history[0]["worker_id"] == "w1"


def test_get_unknown_job_is_404(client: TestClient) -> None:
    assert client.get(f"/jobs/{uuid.uuid4()}").status_code == 404


def test_get_malformed_id_is_422(client: TestClient) -> None:
    assert client.get("/jobs/not-a-uuid").status_code == 422


# ------------------------------------------------------------ list and retry


def _make_dead(store: JobStore) -> uuid.UUID:
    job_id = store.enqueue("send", {}, max_attempts=1).job.id
    job = store.claim("w1")
    assert job is not None and job.lease_token is not None
    store.fail(job_id, job.lease_token, "boom")
    return job_id


def test_list_filters_by_status(client: TestClient, store: JobStore) -> None:
    dead_id = _make_dead(store)
    client.post("/jobs", json={"name": "send"})
    dead = client.get("/jobs", params={"status": "dead"}).json()
    assert [j["id"] for j in dead] == [str(dead_id)]
    assert len(client.get("/jobs").json()) == 2


def test_list_rejects_unknown_status(client: TestClient) -> None:
    assert client.get("/jobs", params={"status": "weird"}).status_code == 422


def test_retry_dead_job_requeues_it(client: TestClient, store: JobStore) -> None:
    dead_id = _make_dead(store)
    res = client.post(f"/jobs/{dead_id}/retry")
    assert res.status_code == 200
    assert res.json()["status"] == "queued" and res.json()["attempts"] == 0


def test_retry_non_dead_job_is_409(client: TestClient) -> None:
    job_id = client.post("/jobs", json={"name": "send"}).json()["id"]
    assert client.post(f"/jobs/{job_id}/retry").status_code == 409


def test_retry_unknown_job_is_404(client: TestClient) -> None:
    assert client.post(f"/jobs/{uuid.uuid4()}/retry").status_code == 404


# ---------------------------------------------------------------------- stats


def test_stats_endpoint_shape(client: TestClient) -> None:
    client.post("/jobs", json={"name": "send"})
    body = client.get("/stats").json()
    assert body["by_status"] == {"queued": 1, "running": 0, "succeeded": 0, "dead": 0}
    assert body["active_workers"] == 0
    assert body["oldest_queued_age_seconds"] is not None
