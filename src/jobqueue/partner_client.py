"""Client for the partner API. Turns HTTP outcomes into the worker's error types.

  timeout / connection error / 408 / 429 / 5xx -> RetryableError (backoff, try again)
  other 4xx                                    -> PermanentError (dead-letter)
  2xx                                          -> result dict stored on the job

The Idempotency-Key is the JOB ID: it is identical on every retry and every
redelivery of the same job, so the partner can recognise a repeat.
"""

from __future__ import annotations

from typing import Any

import httpx

from .store import JobRecord
from .worker import PermanentError, RetryableError


def _retry_after(resp: httpx.Response) -> float | None:
    try:
        return float(resp.headers["Retry-After"])
    except (KeyError, ValueError):
        return None


class PartnerClient:
    def __init__(self, client: httpx.Client, timeout: float = 5.0) -> None:
        self.client = client
        self.timeout = timeout

    @classmethod
    def from_url(cls, base_url: str, timeout: float = 5.0) -> PartnerClient:
        return cls(httpx.Client(base_url=base_url), timeout)

    def send(self, job: JobRecord) -> dict[str, Any]:
        """This is the job handler for `partner_call`."""
        try:
            resp = self.client.post(
                "/actions",
                json={"job_id": str(job.id), "payload": job.payload},
                headers={"Idempotency-Key": str(job.id)},
                timeout=self.timeout,
            )
        except httpx.TransportError as exc:
            raise RetryableError(f"partner unreachable or timed out: {type(exc).__name__}") from exc

        if resp.status_code in (408, 429):
            raise RetryableError(
                f"partner asked us to retry ({resp.status_code})", _retry_after(resp)
            )
        if resp.status_code >= 500:
            raise RetryableError(f"partner error {resp.status_code}")
        if resp.status_code >= 400:
            raise PermanentError(f"partner rejected the request ({resp.status_code})")

        result: dict[str, Any] = resp.json()
        return result
