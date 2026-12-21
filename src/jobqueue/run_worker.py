"""Worker process entrypoint: `python -m jobqueue.run_worker`.

SIGTERM/SIGINT (docker stop, Ctrl+C) ask the loop to stop. The job being processed
is finished first; then the process exits. SIGKILL cannot be caught: that case is
covered by lease expiry and the reaper.
"""

from __future__ import annotations

import logging
import signal
import threading
from types import FrameType

from .config import get_settings
from .db import make_engine
from .handlers import HANDLERS
from .store import JobStore
from .worker import Worker

log = logging.getLogger("jobqueue.run_worker")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    worker = Worker(
        JobStore(make_engine(settings.database_url)),
        HANDLERS,
        lease_seconds=settings.worker_lease_seconds,
        poll_interval=settings.worker_poll_interval,
        reap_interval=settings.worker_reap_interval,
    )
    stop = threading.Event()

    def request_stop(signum: int, frame: FrameType | None) -> None:
        log.info("signal %s received; finishing current job then exiting", signum)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    log.info("worker %s started", worker.worker_id)
    worker.run_forever(stop)
    log.info("worker %s stopped cleanly", worker.worker_id)


if __name__ == "__main__":
    main()
