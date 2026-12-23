# Durable Job Queue

A small background job queue with workers, using **PostgreSQL as the only
infrastructure** (no Redis, Celery, Kafka, or RabbitMQ).

- Submit named jobs with a JSON payload, optional priority, and optional `run_at`.
- Several workers run concurrently and recover jobs if a worker crashes mid-job.
- Failed jobs retry with exponential backoff, then move to a **dead** state for a human.
- Retried submissions (`Idempotency-Key`) never create duplicate jobs.
- Includes a mock partner API (slow, flaky, keeps receipts) and a job type that calls it.

**Delivery guarantee: at-least-once.** No accepted job is lost, but a handler may run
more than once, so handlers must be idempotent. Read [LIMITATIONS.md](LIMITATIONS.md)
before writing a job type, and [DESIGN.md](DESIGN.md) for the reasoning behind the design.

## Quick start

Requires Docker with Compose v2.

```bash
docker compose up --build
```

This starts PostgreSQL, applies the migrations (`migrate` runs once and exits), then
starts the API on <http://localhost:8000>, **3 workers**, and the mock partner on
<http://localhost:9000>.

Submit a job and watch it run:

```bash
curl -X POST localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-1" \
  -d '{"name": "partner_call", "payload": {"x": 1}}'

curl localhost:8000/jobs/<id>      # status, result, attempt history
curl localhost:8000/stats          # counts, queue age, active workers
curl localhost:9000/receipts       # what the partner really received and applied
```

> Windows `cmd`: use double quotes and escape the inner ones, for example
> `-d "{\"name\":\"partner_call\",\"payload\":{\"x\":1}}"`.

Use a different number of workers: `docker compose up --build --scale worker=5`.
The interactive API docs are at <http://localhost:8000/docs>.

## API

| Method and path | Purpose |
|---|---|
| `POST /jobs` | Submit a job. `201` created, `200` replay of an earlier identical submission, `409` same `Idempotency-Key` with a different body, `422` invalid. |
| `GET /jobs/{id}` | Status, result, last error, and full attempt history. `404` if unknown. |
| `GET /stats` | Operator health: a `status` of `ok`, `degraded` or `critical` with `reasons`, plus job counts by status, queue lag (`ready`, `scheduled`, oldest ready age), running and expired leases, dead jobs, throughput over 1 and 5 minutes, and active workers (heartbeat within 30 s). |
| `GET /jobs?status=&limit=&offset=` | List jobs, newest first. Use `status=dead` to find jobs needing attention. |
| `POST /jobs/{id}/retry` | Operator action: put a `dead` job back in the queue (attempts reset, history kept). `409` if the job is not dead. |
| `GET /health` | Liveness. |

**Submit body**

| Field | Default | Rules |
|---|---|---|
| `name` | required | 1-100 chars; must be a registered job type |
| `payload` | `{}` | JSON object, at most 64 KB (`413` above) |
| `priority` | `0` | -100 to 100, **higher runs first** |
| `run_at` | now | ISO 8601 **with a timezone**, e.g. `2026-12-20T10:00:00Z` |
| `max_attempts` | `5` | 1 to 20 |

Header: `Idempotency-Key` (1-200 chars, optional). Same key + same body returns the
original job; same key + different body is a `409`.

## How a job moves

```mermaid
stateDiagram-v2
    [*] --> queued: POST /jobs
    queued --> running: worker claims it (attempts + 1)
    running --> succeeded: handler returns
    running --> queued: retryable failure or lease expired (after backoff)
    running --> dead: permanent failure or attempts used up
    dead --> queued: POST /jobs/{id}/retry (attempts reset)
```

- **Claim:** one atomic `UPDATE ... FOR UPDATE SKIP LOCKED`, so workers never block each
  other or take the same job. The claim writes a lease token and an expiry time.
- **Heartbeat:** while a handler runs, the worker extends the lease every `lease / 3`.
- **Fencing:** completing or failing a job only works while the caller still holds the
  current lease token. A paused worker that wakes up late is rejected.
- **Crash recovery:** a reaper (run by every worker) requeues jobs whose lease expired.
  A crash uses up one attempt.
- **Retry:** delay is random between 0 and `min(15 min, 5 s * 2^(attempt-1))`
  ("full jitter"); a partner `Retry-After` is used as a minimum.

## Writing a job type

1. Write a function `def my_job(job: JobRecord) -> dict[str, Any]` in
   `src/jobqueue/handlers.py` and add it to `HANDLERS`.
2. Return a JSON-serializable dict. It is stored as the job's `result`.
3. Signal failure with `RetryableError("...")` (temporary) or `PermanentError("...")`
   (never retry). Any other exception counts as retryable.
4. **Make it idempotent.** Pass `str(job.id)` as the idempotency key to anything you call.
5. **Set timeouts** on all outbound calls.

## Configuration

Environment variables (a `.env` file also works):

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | local Postgres | SQLAlchemy URL (`postgresql+psycopg://...`) |
| `WORKER_LEASE_SECONDS` | `30` | How long a claim lasts without a heartbeat |
| `WORKER_POLL_INTERVAL` | `1` | Seconds between polls when idle |
| `WORKER_REAP_INTERVAL` | `10` | Seconds between crash-recovery sweeps |
| `WORKER_MAX_RUNTIME_SECONDS` | `60` | A job running longer stops being heartbeated and is taken back. Must be larger than `PARTNER_TIMEOUT_SECONDS`. |
| `PARTNER_URL` | `http://localhost:9000` | Partner API base URL |
| `PARTNER_TIMEOUT_SECONDS` | `5` | Per-request timeout to the partner |

Mock partner (set on the `partner` service): `PARTNER_MIN_DELAY`, `PARTNER_MAX_DELAY`,
`PARTNER_ERROR_RATE`, `PARTNER_RATE_LIMIT_RATE`, `PARTNER_LOST_RESPONSE_RATE`,
`PARTNER_DEDUPE` (`false` makes it ignore idempotency keys), `PARTNER_SEED`.

## Development

```bash
python -m venv .venv
.venv\Scripts\activate            # Windows   (Linux/macOS: source .venv/bin/activate)
pip install -e ".[dev]"           # adjust to the extras defined in pyproject.toml
docker compose up -d db           # tests can also start their own Postgres
make lint type test               # ruff, mypy, pytest
```

Tests use a real PostgreSQL 15. By default they start a throwaway container with
testcontainers (Docker required); set `TEST_DATABASE_URL` to use an existing database.

| Test file | What it proves |
|---|---|
| `test_schema.py` | Migration, constraints, indexes |
| `test_store.py` | Idempotency, claim order, no double-claim, fencing, crash recovery, retry, dead-letter |
| `test_worker.py`, `test_worker_loop.py` | Error mapping, heartbeat, lost-lease handling, graceful shutdown |
| `test_api.py`, `test_api_extras.py` | Status codes, validation, payload limit, operator endpoints, `/stats` shape |
| `test_stats.py` | Stats numbers and the ok / degraded / critical verdict |
| `test_worker_limits.py` | `max_runtime` takes back a hung job; worker settings are validated |
| `test_partner.py` | Partner behavior, client error mapping, lost-response-then-retry applies once |
| `test_chaos.py` | Real workers `SIGKILL`ed mid-job; no job lost; partner receipts show one effect per job |
| `test_soak.py` | 2,000 jobs, 6 workers, random kills (about 1-2 min; `SOAK_JOBS` changes the size) |

Run only the slow ones: `pytest tests/test_chaos.py tests/test_soak.py -v -s`.

## Project layout

```
src/jobqueue/
  main.py            FastAPI app and wiring
  api.py             HTTP routes (thin)
  schemas.py         Request/response models
  store.py           All queue logic and SQL (JobStore)
  worker.py          Worker loop, heartbeat, error mapping
  run_worker.py      Worker process entrypoint (SIGTERM handling)
  handlers.py        Job-type registry
  partner_client.py  Partner API client
  mock_partner.py    Mock partner API (slow, flaky, receipts)
  backoff.py         Retry delay
  models.py, db.py, config.py, migrate.py
migrations/          Alembic migrations
tests/               Unit, API, chaos, and soak tests
```