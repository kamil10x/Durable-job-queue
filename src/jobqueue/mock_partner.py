"""Mock partner API: slow, randomly failing, and it keeps receipts.

Run: `uvicorn jobqueue.mock_partner:app --port 9000`.

POST /actions is the "side effect" (think: send an email, charge a card). The
receipts are the ground truth the chaos test checks: they show how many times an
action was really applied, no matter what the queue believes.

Failure modes (all rates are env-configurable, see config_from_env):
  * 503 before doing anything          -> safe to retry
  * 429 with Retry-After               -> safe to retry later
  * action APPLIED but the reply is a 503 ("lost response") -> the nasty one:
    the caller cannot tell it happened, so it retries. Only the Idempotency-Key
    (dedupe) stops the second application.
"""

from __future__ import annotations

import os
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field


@dataclass
class PartnerConfig:
    min_delay: float = 0.2
    max_delay: float = 1.5
    error_rate: float = 0.2
    rate_limit_rate: float = 0.05
    lost_response_rate: float = 0.1
    dedupe: bool = True  # honour Idempotency-Key. False shows what happens without it.
    seed: int | None = None


def config_from_env() -> PartnerConfig:
    def num(name: str, default: float) -> float:
        return float(os.environ.get(name, default))

    seed = os.environ.get("PARTNER_SEED")
    return PartnerConfig(
        min_delay=num("PARTNER_MIN_DELAY", 0.2),
        max_delay=num("PARTNER_MAX_DELAY", 1.5),
        error_rate=num("PARTNER_ERROR_RATE", 0.2),
        rate_limit_rate=num("PARTNER_RATE_LIMIT_RATE", 0.05),
        lost_response_rate=num("PARTNER_LOST_RESPONSE_RATE", 0.1),
        dedupe=os.environ.get("PARTNER_DEDUPE", "true").lower() != "false",
        seed=int(seed) if seed else None,
    )


class ActionRequest(BaseModel):
    job_id: str = Field(min_length=1)
    payload: dict[str, Any] = Field(default_factory=dict)


class PartnerState:
    def __init__(self, config: PartnerConfig, sleep: Callable[[float], None]) -> None:
        self.config = config
        self.sleep = sleep
        self._rng = random.Random(config.seed)
        self._lock = threading.Lock()
        self.receipts: dict[str, dict[str, Any]] = {}

    def roll(self) -> float:
        with self._lock:
            return self._rng.random()

    def delay(self) -> float:
        with self._lock:
            return self._rng.uniform(self.config.min_delay, self.config.max_delay)

    def apply(self, key: str, job_id: str) -> bool:
        """Record the request. Returns True if it was a duplicate that was NOT re-applied."""
        with self._lock:
            rec = self.receipts.setdefault(key, {"job_id": job_id, "requests": 0, "applied": 0})
            rec["requests"] += 1
            if self.config.dedupe and rec["applied"] >= 1:
                return True
            rec["applied"] += 1
            return False

    def snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {k: dict(v) for k, v in self.receipts.items()}

    def clear(self) -> None:
        with self._lock:
            self.receipts.clear()


def create_app(
    config: PartnerConfig | None = None, sleep: Callable[[float], None] = time.sleep
) -> FastAPI:
    app = FastAPI(title="mock-partner")
    state = PartnerState(config or PartnerConfig(), sleep)
    app.state.partner = state

    @app.post("/actions")
    def create_action(
        body: ActionRequest,
        idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1)],
    ) -> JSONResponse:
        cfg = state.config
        state.sleep(state.delay())

        if body.payload.get("partner_behavior") == "reject":  # test hook: permanent error
            return JSONResponse({"error": "request rejected"}, status_code=400)

        roll = state.roll()
        if roll < cfg.error_rate:
            return JSONResponse({"error": "temporarily unavailable"}, status_code=503)
        if roll < cfg.error_rate + cfg.rate_limit_rate:
            return JSONResponse(
                {"error": "slow down"}, status_code=429, headers={"Retry-After": "1"}
            )

        duplicate = state.apply(idempotency_key, body.job_id)

        if state.roll() < cfg.lost_response_rate:  # applied, but the caller never finds out
            return JSONResponse({"error": "upstream timeout"}, status_code=503)
        return JSONResponse({"receipt_id": idempotency_key, "duplicate": duplicate})

    @app.get("/receipts")
    def list_receipts() -> dict[str, dict[str, Any]]:
        return state.snapshot()

    @app.post("/reset")
    def reset() -> dict[str, str]:
        state.clear()
        return {"status": "cleared"}

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app(config_from_env())
