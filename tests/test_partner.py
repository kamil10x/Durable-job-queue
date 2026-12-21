"""Mock partner behaviour, the client's error mapping, and the key at-least-once case."""

from __future__ import annotations

import random
from collections.abc import Callable

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Engine, text

from jobqueue import models
from jobqueue.mock_partner import PartnerConfig, PartnerState, create_app
from jobqueue.partner_client import PartnerClient
from jobqueue.store import JobRecord, JobStore
from jobqueue.worker import PermanentError, RetryableError, Worker


def _no_sleep(_: float) -> None:
    return None


def _reliable() -> PartnerConfig:
    return PartnerConfig(error_rate=0.0, rate_limit_rate=0.0, lost_response_rate=0.0)


def _partner_state(app: FastAPI) -> PartnerState:
    state: PartnerState = app.state.partner
    return state


@pytest.fixture
def store(clean_db: Engine) -> JobStore:
    return JobStore(clean_db, rng=random.Random(0))


def _job(store: JobStore, payload: dict[str, object] | None = None) -> JobRecord:
    return store.enqueue("partner_call", payload or {"x": 1}).job


def _client_with(handler: Callable[[httpx.Request], httpx.Response]) -> PartnerClient:
    http = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://partner")
    return PartnerClient(http)


# ---------------------------------------------------------------- mock partner


def test_partner_dedupes_repeated_key() -> None:
    app = create_app(_reliable(), sleep=_no_sleep)
    c = TestClient(app)
    body = {"job_id": "j1", "payload": {}}
    first = c.post("/actions", json=body, headers={"Idempotency-Key": "k"})
    second = c.post("/actions", json=body, headers={"Idempotency-Key": "k"})
    assert first.json()["duplicate"] is False and second.json()["duplicate"] is True
    assert c.get("/receipts").json()["k"] == {"job_id": "j1", "requests": 2, "applied": 1}


def test_partner_without_dedupe_applies_twice() -> None:
    cfg = _reliable()
    cfg.dedupe = False
    c = TestClient(create_app(cfg, sleep=_no_sleep))
    for _ in range(2):
        c.post("/actions", json={"job_id": "j1"}, headers={"Idempotency-Key": "k"})
    assert c.get("/receipts").json()["k"]["applied"] == 2  # the duplicate-effect bug


def test_partner_503_has_no_effect() -> None:
    cfg = _reliable()
    cfg.error_rate = 1.0
    c = TestClient(create_app(cfg, sleep=_no_sleep))
    res = c.post("/actions", json={"job_id": "j1"}, headers={"Idempotency-Key": "k"})
    assert res.status_code == 503
    assert c.get("/receipts").json() == {}


def test_partner_429_has_retry_after() -> None:
    cfg = _reliable()
    cfg.rate_limit_rate = 1.0
    c = TestClient(create_app(cfg, sleep=_no_sleep))
    res = c.post("/actions", json={"job_id": "j1"}, headers={"Idempotency-Key": "k"})
    assert res.status_code == 429 and res.headers["Retry-After"] == "1"


def test_partner_lost_response_still_applies_the_action() -> None:
    cfg = _reliable()
    cfg.lost_response_rate = 1.0
    c = TestClient(create_app(cfg, sleep=_no_sleep))
    res = c.post("/actions", json={"job_id": "j1"}, headers={"Idempotency-Key": "k"})
    assert res.status_code == 503  # the caller sees a failure...
    assert c.get("/receipts").json()["k"]["applied"] == 1  # ...but it really happened


# ----------------------------------------------------------- client error mapping


def test_client_returns_result_on_200(store: JobStore) -> None:
    client = _client_with(lambda req: httpx.Response(200, json={"receipt_id": "r1"}))
    assert client.send(_job(store)) == {"receipt_id": "r1"}


def test_client_sends_job_id_as_idempotency_key(store: JobStore) -> None:
    seen: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req.headers["Idempotency-Key"])
        return httpx.Response(200, json={})

    job = _job(store)
    client = _client_with(handler)
    client.send(job)
    client.send(job)
    assert seen == [str(job.id), str(job.id)]  # same key on every attempt


def test_client_maps_5xx_to_retryable(store: JobStore) -> None:
    client = _client_with(lambda req: httpx.Response(503))
    with pytest.raises(RetryableError):
        client.send(_job(store))


def test_client_maps_429_to_retryable_with_retry_after(store: JobStore) -> None:
    client = _client_with(lambda req: httpx.Response(429, headers={"Retry-After": "7"}))
    with pytest.raises(RetryableError) as info:
        client.send(_job(store))
    assert info.value.retry_after == 7.0


def test_client_maps_4xx_to_permanent(store: JobStore) -> None:
    client = _client_with(lambda req: httpx.Response(400))
    with pytest.raises(PermanentError):
        client.send(_job(store))


def test_client_maps_timeout_to_retryable(store: JobStore) -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("too slow", request=req)

    with pytest.raises(RetryableError):
        _client_with(handler).send(_job(store))


# --------------------------------------------- the at-least-once guarantee, end to end


def test_lost_response_then_retry_applies_exactly_once(store: JobStore, clean_db: Engine) -> None:
    """Partner applies the action but the reply is lost. The job is retried, the
    partner sees the same key, and the real-world effect still happens once."""
    app = create_app(_reliable(), sleep=_no_sleep)
    partner = _partner_state(app)
    worker = Worker(store, {"partner_call": PartnerClient(TestClient(app)).send})
    job_id = store.enqueue("partner_call", {"x": 1}).job.id

    partner.config.lost_response_rate = 1.0
    worker.run_once()
    job = store.get(job_id)
    assert job is not None and job.status == models.QUEUED  # worker thinks it failed

    partner.config.lost_response_rate = 0.0
    with clean_db.begin() as conn:
        conn.execute(text("UPDATE jobs SET run_at = now() WHERE id = :id"), {"id": job_id})
    worker.run_once()

    job = store.get(job_id)
    assert job is not None and job.status == models.SUCCEEDED
    assert job.result is not None and job.result["duplicate"] is True
    receipt = partner.receipts[str(job_id)]
    assert receipt["requests"] == 2 and receipt["applied"] == 1


def test_rejected_payload_is_dead_lettered(store: JobStore) -> None:
    app = create_app(_reliable(), sleep=_no_sleep)
    worker = Worker(store, {"partner_call": PartnerClient(TestClient(app)).send})
    job_id = store.enqueue("partner_call", {"partner_behavior": "reject"}).job.id
    worker.run_once()
    job = store.get(job_id)
    assert job is not None and job.status == models.DEAD
