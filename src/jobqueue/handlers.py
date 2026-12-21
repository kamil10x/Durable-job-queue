"""Job-type registry: job name -> function that does the work.

Adding a job type = write a function and add one line to HANDLERS. The API uses the
keys to reject unknown names; the worker uses the values to run jobs.
Handlers signal failure by raising RetryableError or PermanentError (see worker.py).
"""

from __future__ import annotations

from typing import Any

from .config import get_settings
from .partner_client import PartnerClient
from .store import JobRecord
from .worker import Handler


def echo(job: JobRecord) -> dict[str, Any]:
    """Demo handler: returns its payload. Handy for smoke-testing the whole stack."""
    return {"echo": job.payload}


_settings = get_settings()
_partner = PartnerClient.from_url(_settings.partner_url, _settings.partner_timeout_seconds)

HANDLERS: dict[str, Handler] = {
    "echo": echo,
    "partner_call": _partner.send,
}
