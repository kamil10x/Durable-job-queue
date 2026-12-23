# DESIGN.md --- Durable Job Queue (Week 1)

Status: draft for mentor review. Nothing is built before this is
reviewed. Author: Shaik Kamil Date: 2026-12-13

------------------------------------------------------------------------

## 1. Goal in one paragraph

> **In simple terms:** This service accepts background tasks, saves them
> in PostgreSQL, and lets workers process them. If a worker crashes or a
> task fails, the service can try again. Tasks that keep failing remain
> available for a human to inspect.

A Postgres-only background job service. Clients submit named jobs over
HTTP; any number of workers claim and run them; workers may die at any
moment; failed jobs retry with backoff; jobs that never succeed are kept
for a human to inspect and retry; a retried submission never creates a
second job; operators can see health via `GET /stats`. One shipped job
type calls a slow, randomly failing partner API.

### System overview

``` mermaid
flowchart LR
    Client[Client] -->|POST /jobs| API[FastAPI]
    API -->|Save job| DB[(PostgreSQL)]
    API -->|Return job ID| Client
    DB -->|Workers claim jobs| W1[Worker 1]
    DB -->|Workers claim jobs| W2[Worker 2]
    W1 --> Handler[Job handler]
    W2 --> Handler
    Handler --> Partner[Partner API]
    W1 -->|Heartbeat and result| DB
    W2 -->|Heartbeat and result| DB
    Operator[Operator] -->|GET /stats / inspect / retry| API
```

**How to read it:** The API receives and stores a job. Workers take
ready jobs from PostgreSQL and run them. They report progress and
results back to PostgreSQL. The operator uses the API to check the queue
and manage failed jobs.

## 2. The guarantee (stated precisely)

### What the system promises

1.  **No job is ever lost.** Once `POST /jobs` returns 2xx, the job row
    is committed in Postgres. Rows are never deleted by the system. A
    job only leaves `queued`/`running` by a *fenced* transition to
    `succeeded` or `dead`. At any moment, every submitted job is in
    exactly one of: `queued`, `running`, `succeeded`, `dead`.
2.  **At-least-once execution.** A job whose handler has started will be
    run again if the worker dies, hangs past its lease, or the attempt
    fails with a retryable error, until it succeeds or exhausts
    `max_attempts`.
3.  **Exactly-once *recorded outcome*.** A job is marked `succeeded` at
    most once, and only by the worker that currently holds its lease
    (fencing token). A worker that lost its lease (a "zombie") cannot
    overwrite state.
4.  **Exactly-once *submission*.** Two `POST /jobs` calls carrying the
    same `Idempotency-Key` produce one job.

### What the system does NOT promise

> **Important distinction:** The queue can protect the job record in
> PostgreSQL, but it cannot automatically guarantee that an external
> service performs an action only once.

-   **Not exactly-once side effects.** If a worker dies after the
    handler performed an external effect (e.g. the partner API accepted
    a request) but before the database records success, the job will run
    again and the effect can happen twice. This is unavoidable with an
    external system we cannot enlist in our transaction.

### What job authors must do

-   Every handler must be **idempotent with respect to its external
    effects**.
-   The framework gives each handler a **stable idempotency key = the
    job id** (the same across all attempts). Handlers must pass it to
    any downstream system that supports idempotency keys (the partner
    API call does this), or otherwise make the effect safe to repeat
    (upsert, "send if not sent" check, etc.).
-   Handlers must finish within the job type's `timeout` and must not
    assume they run only once.
-   Handlers must raise `RetryableError` for transient failures and
    `PermanentError` for failures that retrying cannot fix. Any other
    exception is treated as retryable.

### Consequence for the partner API

The key situation is the gap between the partner accepting a request and
PostgreSQL recording the job as successful:

``` mermaid
sequenceDiagram
    participant Worker
    participant Partner
    participant DB as PostgreSQL
    Worker->>Partner: Send request (job ID as idempotency key)
    Partner-->>Worker: Request accepted
    Note over Worker: Worker may crash here
    Worker->>DB: Record job as succeeded
```

If the worker crashes at the note, the queue may retry the job. The
partner's idempotency-key support determines whether that repeated
request creates a duplicate effect.

-   If the mock partner honours an idempotency key: effects are
    exactly-once end to end.
-   If it does not: duplicates are possible only for jobs whose worker
    was killed in the window between "partner accepted" and "we
    committed success". The chaos/soak tests measure exactly that set
    and assert that every duplicate belongs to a job that had an attempt
    interrupted. See open question Q1.

## 3. API contract

> **In simple terms:** This section defines how a client creates a job,
> checks its status, and how an operator checks or manages the queue.

### API flow

``` mermaid
flowchart TD
    A[Client submits POST /jobs] --> B{Request valid?}
    B -->|No| C[Return validation error]
    B -->|Yes| D[Save job in PostgreSQL]
    D --> E[Return 201 Created]
    F[Client checks GET /jobs/id] --> G[Return current job and attempt history]
    H[Operator calls GET /stats] --> I[Return queue and worker health]
```

### `POST /jobs`

Request body:

``` json
{
  "name": "partner.call",
  "payload": {"...": "..."},
  "priority": 0,
  "run_at": "2026-12-14T10:00:00Z",
  "max_attempts": 5
}
```

Header: `Idempotency-Key: <opaque string, 1–200 chars>` (optional).

Decisions:

  -----------------------------------------------------------------------
  Topic                               Decision
  ----------------------------------- -----------------------------------
  `name`                              Must be a registered job type,
                                      otherwise `422`. Rejecting early
                                      beats a job that can never run.

  `payload`                           JSON object, max 64 KB serialized,
                                      else `413 Payload Too Large`.
                                      Stored as `jsonb`.

  `priority`                          Integer in `[-100, 100]`, default
                                      `0`. **Higher number runs first.**

  `run_at`                            Optional, must be timezone-aware
                                      (naive → `422`). Default is the
                                      database's `now()`. Past values
                                      mean "run immediately".

  `max_attempts`                      Optional, `1..20`, default per job
                                      type (5). Counts every attempt
                                      including ones lost to a crash.

  Response                            `201` with the job on creation;
                                      `200` with the *original* job on an
                                      idempotent replay.

  Same key, different request         `409 Conflict` (see §6).

  No key supplied                     Every call creates a new job. This
                                      is documented in the README.
  -----------------------------------------------------------------------

### `GET /jobs/{id}`

Returns:
`id, name, status, priority, run_at, attempts, max_attempts, payload, result, last_error, created_at, started_at, finished_at`,
plus an `attempt_history` list (attempt number, worker, outcome, error,
timings). `404` for unknown id, `422` for a malformed id.

### `GET /stats`

Returns (all computed in SQL, cheap, index-backed):

-   `jobs_by_status`: queued / running / succeeded / dead counts
-   `queue`: `ready` (queued and due now), `scheduled` (queued with
    future `run_at`, includes jobs waiting on retry backoff),
    `oldest_ready_age_seconds` (the key lag indicator)
-   `running`: count, and `expired_leases` (running jobs whose lease has
    lapsed and not yet reaped; should be \~0)
-   `dead`: count, and age of the oldest dead job
-   `throughput`: succeeded and failed attempts in the last 1 and 5
    minutes
-   `workers`: active workers (heartbeat within the last 30 s)
-   `status`: `"ok"`, `"degraded"` or `"critical"` with the reasons.
    Example rules: no active workers while `ready > 0` → critical;
    `oldest_ready_age_seconds` above a threshold → degraded; any dead
    jobs → degraded.

### Operator endpoints (my design, outside the fixed contract)

-   `GET /jobs?status=dead&limit=...` --- list jobs by status, to find
    dead ones.
-   `POST /jobs/{id}/retry` --- only valid for `dead` jobs; resets to
    `queued`, `attempts = 0`, keeps history.
-   `GET /health` --- liveness + DB connectivity (for docker compose and
    CI).

## 4. Data model

> **In simple terms:** `jobs` stores the current state of each job.
> `job_attempts` stores the history of each try. `workers` records which
> workers are alive.

### How the tables relate

``` mermaid
erDiagram
    JOBS ||--o{ JOB_ATTEMPTS : "has attempt history"
    JOBS {
        uuid id PK
        text name
        jsonb payload
        text status
        int attempts
        int max_attempts
        uuid lease_token
        text locked_by
        timestamptz lease_expires_at
    }
    JOB_ATTEMPTS {
        uuid id PK
        uuid job_id FK
        int attempt_no
        text worker_id
        text outcome
        text error
    }
    WORKERS {
        text id PK
        timestamptz started_at
        timestamptz last_heartbeat_at
        uuid current_job_id
    }
```

    jobs
      id                uuid pk (server-generated)
      name              text not null
      payload           jsonb not null
      priority          smallint not null default 0
      status            text not null  -- queued | running | succeeded | dead
      run_at            timestamptz not null default now()
      attempts          int not null default 0
      max_attempts      int not null
      idempotency_key   text null
      request_hash      text null      -- sha256 of canonical (name, payload, priority, run_at, max_attempts)
      lease_token       uuid null      -- fencing token, new on every claim
      locked_by         text null      -- worker id
      lease_expires_at  timestamptz null
      result            jsonb null
      last_error        text null
      created_at, updated_at, started_at, finished_at   timestamptz

    job_attempts          -- append-only history for humans
      id, job_id, attempt_no, worker_id, started_at, finished_at,
      outcome (succeeded | failed_retry | failed_permanent | lease_expired), error

    workers
      id text pk, started_at, last_heartbeat_at, current_job_id

Indexes:

-   `UNIQUE (idempotency_key) WHERE idempotency_key IS NOT NULL` --- the
    dedupe guarantee is enforced by the database, not by application
    code.
-   Partial index `(priority DESC, run_at, id) WHERE status = 'queued'`
    --- claim query.
-   Partial index `(lease_expires_at) WHERE status = 'running'` ---
    reaper query.
-   Index on `(status, finished_at)` --- stats windows.

Constraints (`CHECK`): valid status values; `attempts <= max_attempts`;
a `running` row must have `lease_token`, `locked_by`, `lease_expires_at`
non-null.

**Dead jobs live in the same table** with `status = 'dead'`; they are
never deleted. A separate dead-letter table was rejected (§9).

All time comparisons use the **database clock** (`now()`), never worker
clocks, so skewed worker machines cannot break leases or `run_at`.

## 5. Worker design

### State machine

> **State meanings:** `queued` means waiting to be claimed; `running`
> means a worker currently owns a lease; `succeeded` means the handler
> completed; `dead` means automatic processing has stopped and human
> attention may be needed.

### Job lifecycle diagram

``` mermaid
stateDiagram-v2
    [*] --> queued: submit
    queued --> running: worker claims job
    running --> succeeded: success
    running --> queued: retryable failure / lease expires
    running --> dead: permanent failure / attempts exhausted
    dead --> queued: human requests retry
```

                submit
                  │
                  ▼
              ┌────────┐  claim (attempts+1, new lease)  ┌─────────┐
       ┌─────▶│ queued │────────────────────────────────▶│ running │
       │      └────────┘                                 └────┬────┘
       │          ▲                                           │
       │          │ retryable failure / lease expired,        ├── success ───────▶ succeeded
       │          │ attempts < max  (run_at = now + backoff)  │
       │          └───────────────────────────────────────────┤
       │                                                      └── permanent failure, or
       │  human: POST /jobs/{id}/retry                            attempts >= max ───▶ dead
       └──────────────────────────────────────────────────────────────────────────────┘

### Claiming

> **In simple terms:** A worker selects one due job, marks it as
> running, increments its attempt count, and creates a lease in one
> database operation. Other workers skip the row while it is locked.

A single short transaction:

``` sql
UPDATE jobs SET status='running', attempts=attempts+1,
       lease_token=:new_uuid, locked_by=:worker,
       lease_expires_at = now() + :lease, started_at = now()
WHERE id = (
  SELECT id FROM jobs
  WHERE status='queued' AND run_at <= now()
  ORDER BY priority DESC, run_at, id
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
RETURNING *;
```

`FOR UPDATE SKIP LOCKED` lets many workers pull concurrently without
blocking each other and without two workers getting the same row. The
claim and the lease are one atomic statement, so there is no window
where a job is "taken" but has no expiry.

### Lease, heartbeat, reaper

> **The three ideas:** A **lease** is a temporary ownership period. A
> **heartbeat** renews that period while the worker is active. The
> **reaper** finds jobs whose leases expired and makes them eligible for
> another attempt or marks them dead.

``` mermaid
flowchart TD
    A[Worker claims job] --> B[Lease starts: 30 seconds]
    B --> C[Heartbeat every 10 seconds]
    C --> D{Worker still owns job?}
    D -->|Yes| E[Continue handler]
    E --> C
    D -->|No / lease expires| F[Reaper finds expired lease]
    F --> G{Attempts left?}
    G -->|Yes| H[Queue job again with backoff]
    G -->|No| I[Mark job dead]
```

-   Lease length: 30 s. The worker extends it every 10 s with
    `UPDATE ... WHERE id=:id AND lease_token=:token`. If that update
    touches 0 rows, the worker lost the job and must abandon it.
-   Heartbeats stop after the job type's `max_runtime`, so a hung
    handler eventually loses its lease and the job is retried elsewhere.
-   **Reaper:** every worker runs the reaper query on a timer (about
    every 10 s, with jitter). No separate singleton process is needed,
    because the query is safe to run concurrently
    (`FOR UPDATE SKIP LOCKED`). It finds `running` rows with
    `lease_expires_at < now()` and either re-queues them (with backoff)
    or marks them `dead` if `attempts >= max_attempts`, recording a
    `lease_expired` attempt.
-   A crash **counts as an attempt**. This stops a job that crashes its
    worker every time (a "poison pill") from looping forever.

### Fencing on completion

> **In simple terms:** Every time a worker claims a job, it receives a
> new unique token. A worker must present that token when updating the
> job. If another worker has taken over, the old token no longer
> matches, so the old worker's update changes zero rows.

``` mermaid
sequenceDiagram
    participant A as Worker A (old)
    participant DB as PostgreSQL
    participant B as Worker B (new)
    A->>DB: Claim job with token A
    Note over A: Worker A pauses; lease expires
    B->>DB: Claim job with token B
    B->>DB: Complete job using token B
    DB-->>B: Update accepted
    A->>DB: Late completion using token A
    DB-->>A: 0 rows updated
    Note over DB: Old worker cannot overwrite new result
```

Every terminal/retry transition is:

``` sql
UPDATE jobs SET ... WHERE id = :id AND status='running' AND lease_token = :token;
```

If it affects 0 rows, the worker was superseded; it discards its outcome
and logs it. This is what makes "recorded outcome exactly once" true
even with zombie workers.

### Retry policy

> **In simple terms:** A temporary failure does not cause an immediate
> retry. The service waits for a randomly chosen delay that generally
> grows after each failed attempt. This helps avoid sending a large
> burst of retries to a partner that is already struggling.

-   Backoff: **exponential with full jitter**:
    `delay = uniform(0, min(cap, base * 2^(attempt-1)))`, `base = 5 s`,
    `cap = 15 min`. Jitter prevents thundering herds against a
    struggling partner.
-   If a handler raises a `RetryableError` carrying a `retry_after`
    (e.g. from a `Retry-After` header), that value is used as a lower
    bound.
-   `PermanentError` → straight to `dead`, no more attempts.
-   Partner API classification: network error / timeout / `5xx` / `429`
    → retryable; other `4xx` → permanent.
-   Retries re-use the same row (`run_at` moves forward), so the job id
    is stable for clients polling it.

### Polling, shutdown

-   Workers poll every \~1 s with jitter when idle, and immediately try
    again after finishing a job. `LISTEN/NOTIFY` is deliberately left
    out of v1 (§9); polling is simple and correct, and NOTIFY could be
    added later as a latency optimisation without changing correctness.
-   `SIGTERM`: stop claiming, let the current job finish within a grace
    period; if it cannot, stop heartbeating and let the lease expire
    (same path as a crash). No special "release" logic that could itself
    be buggy.
-   Each worker runs one job at a time in v1; scale by running more
    workers. In-process concurrency is a possible later change.

## 6. Idempotent submission

> **In simple terms:** If a client sends the same request again because
> it did not receive the first response, the idempotency key lets the
> service return the existing job instead of creating another one.

### Submission decision flow

``` mermaid
flowchart TD
    A[POST /jobs with Idempotency-Key] --> B[Try to insert job]
    B --> C{Was a new row inserted?}
    C -->|Yes| D[Return 201 with new job]
    C -->|No| E[Read existing job for that key]
    E --> F{Does request_hash match?}
    F -->|Yes| G[Return 200 with original job]
    F -->|No| H[Return 409 Conflict]
```

-   Client sends `Idempotency-Key`. Insert is
    `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`.
    If nothing is returned, the existing row is selected and returned.
-   This is safe under concurrent duplicate requests because the unique
    index arbitrates, not an application-level "check then insert".
-   On replay, compare `request_hash`. Same hash → `200` with the
    original job. Different hash → `409`, because the key is being
    reused for a different request, which is almost certainly a client
    bug.
-   Keys are scoped globally (not per job name) for simplicity. Keys
    live as long as the job row (retention: Q5).
-   Replays return the job in its *current* state, not a snapshot of the
    creation response.
-   Separate from this: the **handler** idempotency key is the job id
    (§2). Two different concepts, both documented in the README.

## 7. The partner job type

> **In simple terms:** `partner.call` is the example job that
> demonstrates the full flow: validate its input, call the partner,
> classify the response, and save the result or retry decision.

### Partner job flow

``` mermaid
flowchart TD
    A[Submit partner.call] --> B[Validate payload with Pydantic]
    B --> C[Worker runs handler]
    C --> D[Call mock partner with job ID as idempotency key]
    D --> E{Partner response}
    E -->|Success| F[Store response as result]
    E -->|Network error / timeout / 5xx / 429| G[RetryableError: retry]
    E -->|Other 4xx| H[PermanentError: dead]
```

-   Job name: `partner.call`. Payload is validated with a Pydantic model
    at submission time.
-   Handler calls the mock partner with a hard client-side timeout
    (shorter than the job's `max_runtime`; the heartbeat keeps the lease
    alive while the call is in flight), sends the job id as the
    idempotency key (header name to be confirmed against the mock),
    classifies the response per §5, and stores the partner's response
    body as `result`.
-   The partner client is injected so tests can use the real mock, a
    fake that crashes, or a fake that records every request.

## 8. How the guarantees will be proven (test plan)

> **In simple terms:** Each guarantee has a test that deliberately
> creates the situation it is designed to handle. These tests check the
> database state and, where relevant, what the mock partner actually
> received.

### Test strategy overview

``` mermaid
flowchart TD
    A[Test scenarios] --> B[Normal execution]
    A --> C[Worker crash / SIGKILL]
    A --> D[Slow or failing partner]
    A --> E[Concurrent submissions]
    B --> F[Check job states and attempt history]
    C --> F
    D --> G[Compare database with partner request log]
    E --> H[Verify only one job per idempotency key]
```

  -----------------------------------------------------------------------
  Claim                               Test
  ----------------------------------- -----------------------------------
  No job lost                         Submit N jobs, kill workers
                                      randomly, restart; assert every id
                                      ends `succeeded` or `dead`, none
                                      missing or stuck `running`/`queued`
                                      after a quiet period.

  Claims are exclusive                N workers, M jobs, handler records
                                      its job id; with no kills, each job
                                      runs exactly once.

  Crash recovery                      Kill a worker mid-job with
                                      `SIGKILL`; assert the lease
                                      expires, job is retried, `attempts`
                                      incremented, history shows
                                      `lease_expired`.

  Fencing                             Simulate a zombie: pause a worker
                                      past its lease, let another finish
                                      the job, resume the first; assert
                                      the first cannot change the final
                                      state.

  Retry & backoff                     Handler failing k times then
                                      succeeding; assert attempt count,
                                      increasing `run_at` gaps within the
                                      jitter bounds.

  Dead-letter & manual retry          Always-failing job reaches `dead`
                                      after `max_attempts`; `POST /retry`
                                      revives it; permanent errors skip
                                      retries.

  Idempotent submission               Fire the same key concurrently
                                      (e.g. 50 threads); assert one row.
                                      Same key with different body →
                                      `409`.

  Delivery claim vs reality           Chaos and soak tests compare our DB
                                      to the **mock partner's
                                      received-request log**: every
                                      `succeeded` job was received ≥ 1
                                      time; duplicates only for jobs with
                                      an interrupted attempt; no received
                                      request for a job we never created;
                                      with idempotency honoured, effects
                                      == 1 per job.

  Stats are truthful                  Seed known states; assert `/stats`
                                      numbers match.
  -----------------------------------------------------------------------

Chaos test: small scale, deterministic kill points (before the call,
during, after the call but before commit). Soak test: thousands of jobs,
several workers, random `SIGKILL`s with a supervisor restarting them;
runs in CI with a reduced size and manually at full size.

## 9. Alternatives considered and rejected

> **How to read this section:** Each row records an option that was
> considered and the reason it is not part of this version of the
> design.

  --------------------------------------------------------------------------
  Alternative                            Why rejected
  -------------------------------------- -----------------------------------
  Redis / RabbitMQ / Kafka               Forbidden by the brief; also adds a
                                         second place where jobs can be
                                         lost.

  `SELECT ... FOR UPDATE` without        Workers serialise on the same top
  `SKIP LOCKED`                          row; throughput collapses.

  Optimistic claim                       Thundering contention under many
  (`UPDATE ... WHERE status='queued'`,   workers; more complex than
  retry on 0 rows)                       `SKIP LOCKED`.

  Postgres advisory locks to hold a job  A lock is tied to a DB session; a
                                         long handler would pin a connection
                                         per job. Leases in rows are
                                         visible, queryable and survive
                                         connection drops.

  Long-lived DB transaction for the      Holds a connection and snapshot for
  whole job                              the handler's duration; one slow
                                         partner call would bloat the DB.

  Visibility-timeout without fencing     A zombie could overwrite a newer
  token                                  attempt's result.

  Separate dead-letter table             Moving rows between tables is
                                         another transition that can lose
                                         data; a status value is simpler and
                                         keeps id and history stable.

  Delete jobs on success                 Breaks `GET /jobs/{id}` and the
                                         "never lost" audit. Retention can
                                         be a later, explicit policy.

  Auto-dedupe by payload hash            Legitimately identical jobs (send
                                         the same reminder twice) would be
                                         silently dropped. Dedupe is opt-in
                                         via a client key.

  Client-generated job ids               Invites collisions and enumeration;
                                         the idempotency key already covers
                                         retries.

  `LISTEN/NOTIFY` as the only wake-up    Notifications are lost if nobody is
                                         listening; polling is the source of
                                         truth. May be added as an
                                         optimisation.

  Separate reaper/scheduler process      One more thing that can die and one
                                         more container; a concurrent-safe
                                         reaper inside each worker removes
                                         the single point of failure.

  Exactly-once claims                    Not achievable against an external
                                         partner; I state at-least-once
                                         honestly and push idempotency to
                                         the edge.
  --------------------------------------------------------------------------

## 10. Assumptions I'm making (applied consistently unless the client says otherwise)

> These are the starting assumptions for v1. If the client or mentor
> gives a different requirement, the relevant design decision may need
> to change.

1.  Single Postgres instance with durable commits
    (`synchronous_commit = on`, default fsync). If Postgres loses
    committed data, no queue on top can help.
2.  Job volume is in the thousands to low millions per day, so a polling
    Postgres queue is adequate; we are not aiming for 10k jobs/s.
3.  Payloads are small JSON (≤ 64 KB); large blobs are referenced, not
    embedded.
4.  Handlers can be made idempotent, or the downstream supports
    idempotency keys.
5.  No ordering guarantee between jobs beyond "priority, then `run_at`,
    then id", and no strict FIFO under concurrency or retries.
6.  Priority only orders ready jobs; there is no pre-emption of a
    running low-priority job.
7.  Authentication and multi-tenancy are out of scope for v1 (the API is
    internal).
8.  One timezone-safe clock: the database's.
9.  Handlers have a known maximum runtime (default 60 s) and the partner
    client has a shorter timeout.
10. The mock partner will tell us (or let us observe) what it received,
    so tests can audit it.

## 11. Open questions for the client / mentor

> These points are not yet confirmed. They are listed so the mentor or
> client can make the decisions that affect implementation.

-   **Q1.** Does the partner API support an idempotency key (header or
    field), and how does it behave on a duplicate: return the original
    result, or reject? This decides whether we can claim
    effectively-once for the partner job.
-   **Q2.** Does the mock partner expose a log/endpoint of received
    requests for the chaos and soak tests, or should I record them
    inside a test wrapper?
-   **Q3.** What failure modes does the mock produce (HTTP 5xx, 429,
    timeouts, connection resets, success-but-slow)? Which response codes
    are retryable vs permanent?
-   **Q4.** Is it acceptable that a job may run more than once
    (at-least-once), provided job authors are told? Or is "at-most-once"
    ever preferred for some jobs (e.g. never double-send an email even
    at the cost of a possible loss)? The brief says "no job is ever
    lost", so I'm assuming at-least-once.
-   **Q5.** Retention: should succeeded jobs and idempotency keys be
    kept forever, or expire after N days? (v1 keeps everything and
    documents the growth.)
-   **Q6.** Should a client be able to cancel a queued job? Not in v1;
    easy to add.
-   **Q7.** Does priority starvation matter? Under constant
    high-priority load, low-priority jobs may wait indefinitely in v1.
    Add aging if the client cares.
-   **Q8.** Expected scale (jobs/day, payload size, number of workers)
    and acceptable pickup latency? I assume about 1--2 s.
-   **Q9.** Is `run_at` meant as "not before" (my assumption) or an
    exact-time promise? Delivery will be at or after it, never before.
-   **Q10.** Should the 'max attempts' default and backoff parameters be
    configurable per job type or by the client at submission? v1: per
    job type default, client may override `max_attempts`.
-   **Q11.** Is a result expected to be visible to anyone with the job
    id (no auth)? Are results sensitive?
-   **Q12.** What are the SLOs behind "health at a glance" (what lag
    counts as degraded)? I will start with defaults and make thresholds
    configurable.

## 12. Risks I already see (to be expanded in LIMITATIONS.md)

> These are known limitations or failure scenarios to keep in mind
> during implementation and review.

-   Postgres is a single point of failure and the throughput ceiling.
-   The window between "external effect done" and "success committed"
    always exists; only idempotent handlers close it.
-   Table bloat and index growth from high-churn `UPDATE`s; needs
    autovacuum tuning and a retention policy.
-   A handler that hangs in a C extension or blocking call cannot be
    forcibly stopped in-process; we rely on lease expiry plus fencing,
    and the zombie may still perform side effects until it notices.
-   Heartbeat and reaper correctness depend on timeouts being sanely
    ordered: `partner client timeout < job max_runtime`, and
    `heartbeat interval (10 s) << lease (30 s)`. Misconfiguring these is
    a failure mode; startup validation will reject inconsistent
    settings.
-   Clock correctness relies on DB time; DB failover with clock jump is
    not handled.

## 13. Design for change (a requirement change is coming)

Things I'm keeping cheap to change: job types live in a registry with
per-type config (timeout, max attempts, backoff); the claim query is
isolated in one function (could add per-type concurrency limits or rate
limits); the partner client is injected; the status enum is checked in
one place; schema changes go through Alembic migrations.

## 14. Tech stack summary

Python 3.11, FastAPI, SQLAlchemy 2 (sync engine for the worker, simple
and predictable; API uses the same models), Alembic migrations, Postgres
15, pytest with Docker-based integration tests, ruff and mypy (strict)
with no inline suppressions, `docker compose up` brings up Postgres,
migration step, API, N workers and the mock partner.

## 15. As-built notes (what changed during implementation)

Sections 1-14 are the week-1 design, kept as written so the review history stays
honest. This section records where the finished system differs from it, and how the
open questions were handled. Status: **implemented**, with automated tests for every guarantee (see README).

### 15.1 Differences from the design

| Design said | As built | Why |
|---|---|---|
| Job type named `partner.call` | Registry key is `partner_call` | Underscore avoids any ambiguity with dotted routing or namespacing. Cosmetic. |
| Per-job-type config (timeout, max attempts, backoff) in the registry (§13) | `HANDLERS` is a plain `name -> function` dict. Lease, `max_runtime`, poll and reap intervals are global settings; the client may override `max_attempts`. | Per-type config was not needed by any shipped job. The registry is still the one place to add it. |
| `max_runtime` per job type (§5) | One global `WORKER_MAX_RUNTIME_SECONDS` (default 60 s). After it the worker stops heartbeating, so the lease expires and the job is taken back. The hung handler is not killed (LIMITATIONS 4.1). | Simplest mechanism that keeps a hung job from being stuck. |
| Startup validation of inconsistent settings (§12) | `Worker` rejects `heartbeat_interval > lease/2` and a non-positive `max_runtime`; `run_worker` refuses `PARTNER_TIMEOUT_SECONDS >= WORKER_MAX_RUNTIME_SECONDS`. | Covers the two orderings the design called out. Other settings are not cross-checked. |
| `GET /health`: liveness plus DB connectivity (§3) | Liveness only (`{"status": "ok"}`) | The compose `migrate` step and the `/stats` endpoint already surface database problems; a failing health check would make the API restart-loop during a Postgres blip. |
| Attempt outcomes `failed_retry`, `failed_permanent` (§4) | `retryable_failure`, `permanent_failure` (plus `succeeded`, `lease_expired`) | Clearer names. Used consistently in code, tests and SQL. |
| `/stats` thresholds configurable (Q12) | The lag threshold is a fixed default of 60 s, passed as a parameter to `JobStore.stats()`, not an environment variable. | Kept the surface small; trivial to expose. |
| `/stats` failed attempts | Counts retryable failures, permanent failures and lost leases | A crash is a failed attempt from the operator's point of view. |
| Chaos test with deterministic kill points (§8) | Real `SIGKILL` of a worker that is holding a job right now, chosen at random (seeded). The soak test does the same at larger scale. | Randomised mid-job kills hit the "after the partner accepted, before commit" window across many runs. The partner's receipts are the ground truth. |
| Soak "reduced size in CI, full size manually" (§8) | Default 2,000 jobs; CI sets `SOAK_JOBS=500`. | As designed. |
| `SIGTERM`: finish within a grace period, otherwise stop heartbeating (§5) | The worker finishes the current job and exits. If the process outlives Docker's `stop_grace_period` (40 s), it is `SIGKILL`ed and recovered through lease expiry. | Same end result with less code. |
| Backoff test checks `run_at` gaps (§8) | Backoff bounds are unit-tested in `test_backoff.py`; the store tests check status transitions. Chaos and soak skip real backoff waits (test-only shortcut). | Keeps the suite fast; documented in LIMITATIONS section 5. |

### 15.2 How the open questions were resolved

The partner is our own mock (`mock_partner.py`), so these are our decisions. If the
mentor supplies a different partner, only `partner_client.py` should need to change.

- **Q1 (idempotency):** the mock honours an `Idempotency-Key` header; on a repeat it
  returns success with `duplicate: true` and does not apply the action again. The job
  id is the key. A switch (`PARTNER_DEDUPE=false`) turns this off to demonstrate the
  duplicate-effect failure.
- **Q2 (receipts):** `GET /receipts` returns, per key, how many requests arrived and how
  many were applied. The chaos and soak tests assert on it.
- **Q3 (failure modes):** random delay, 503 before acting, 429 with `Retry-After`, and
  "applied but the reply is a 503". Timeouts, connection errors, 408, 429 and 5xx are
  retryable; other 4xx are permanent.
- **Q4 (delivery):** at-least-once, stated in section 2 and LIMITATIONS section 1.
- **Q5-Q7, Q9-Q11:** unchanged from section 11 (no retention policy, no cancel, no
  priority aging, `run_at` means "not before", no authentication). All are listed in
  LIMITATIONS.md. The 64 KB payload limit from section 3 is enforced (HTTP 413).
- **Q8, Q12:** no scale targets were given; the polling interval is 1 s and the `/stats`
  lag threshold is 60 s.