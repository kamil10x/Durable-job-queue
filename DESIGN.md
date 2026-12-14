# Durable Job Queue

### System design · PostgreSQL-backed background processing

> **In one sentence:** Clients submit jobs through an HTTP API,
> PostgreSQL stores and coordinates them, and workers execute them with
> leases, retries, and safeguards against stale workers.

## At a glance

  -----------------------------------------------------------------------
  Concern                             Design
  ----------------------------------- -----------------------------------
  Source of truth                     PostgreSQL only

  API                                 FastAPI

  Workers                             Python workers; one active job per
                                      worker in v1

  Claim coordination                  Atomic `UPDATE` +
                                      `FOR UPDATE SKIP LOCKED`

  Crash recovery                      30-second leases and a
                                      concurrent-safe reaper

  Retry strategy                      Exponential backoff with full
                                      jitter

  Duplicate submissions               Optional `Idempotency-Key`,
                                      enforced by a unique database index

  Worker safety                       Fencing token on every
                                      state-changing worker operation

  Shipped example                     `partner.call`, which calls a slow,
                                      intermittently failing partner API

  Operations                          `GET /stats`, job inspection,
                                      manual retry, and health check
  -----------------------------------------------------------------------

## 1. The problem this service solves

A client submits work that may take longer than an HTTP request should
remain open. The service stores the work, then lets one of many workers
execute it in the background.

Workers can crash, hang, or lose their database connection. The service
must recover the work without silently losing it or allowing an old
worker to overwrite a newer worker's result.

The first shipped job type, `partner.call`, demonstrates this by calling
a slow partner API that sometimes fails.

### The system in one picture

``` mermaid
flowchart LR
    C[Client] -->|POST /jobs| API[FastAPI]
    API -->|Commit job row| DB[(PostgreSQL)]
    API -->|201 Created / 200 Replay| C

    W1[Worker 1] -->|Claim due job| DB
    W2[Worker 2] -->|Claim due job| DB
    WN[Worker N] -->|Claim due job| DB

    W1 --> H[Job handler]
    W2 --> H
    WN --> H
    H --> P[Mock partner API]

    W1 -->|Heartbeat / outcome| DB
    W2 -->|Heartbeat / outcome| DB
    WN -->|Heartbeat / outcome| DB

    O[Operator] -->|GET /stats / inspect / retry| API
```

**Important:** PostgreSQL is both the durable job store and the
coordination mechanism. There is no Redis, RabbitMQ, or Kafka
dependency.

## 2. Guarantees and boundaries

It is important to distinguish what the queue can guarantee from what it
cannot guarantee about an external service.

### What the service guarantees

1.  **Durable submission:** once `POST /jobs` returns a 2xx response,
    the job row has been committed to PostgreSQL. The service does not
    delete job rows.
2.  **At-least-once execution:** if a worker crashes, its lease expires,
    or an attempt fails retryably, the job is eligible to run again
    until it succeeds or reaches its attempt limit.
3.  **Fenced state changes:** only the worker holding the current lease
    token can complete or retry a running job. A stale worker cannot
    overwrite a newer attempt.
4.  **Idempotent submission when requested:** concurrent requests with
    the same `Idempotency-Key` create one job. Reusing the key with a
    different request returns `409 Conflict`.

Every submitted job is always represented by exactly one row in one of
these states:

``` mermaid
stateDiagram-v2
    [*] --> queued: submit
    queued --> running: worker claims
    running --> succeeded: handler succeeds
    running --> queued: retryable failure / lease expires
    running --> dead: permanent failure / attempts exhausted
    dead --> queued: operator manually retries
```

Rows remain in the `jobs` table after success or failure. A `dead` job
is not deleted; it is retained for investigation and possible manual
retry.

### What the service does not guarantee

**It does not guarantee exactly-once external side effects.**

For example, a worker might: 1. Send a request to the partner API. 2.
Have the partner accept and process the request. 3. Crash before
recording `succeeded` in PostgreSQL.

The queue cannot know whether the external action happened. It must
retry the job, so the partner may receive the action more than once.
This is an unavoidable gap unless the downstream service participates
through an idempotency mechanism.

### What every job handler must do

-   Be safe to execute more than once.
-   Use the stable **job ID** as its downstream idempotency key wherever
    the downstream service supports one.
-   Otherwise make external effects repeat-safe, for example with an
    upsert or a "send only if not already sent" check.
-   Finish within its configured maximum runtime.
-   Raise `RetryableError` for transient failures and `PermanentError`
    when retrying cannot help. Unclassified exceptions are treated as
    retryable.

The job ID is stable across attempts, so the same downstream idempotency
key is reused on every retry.

### Partner API outcome

-   If the mock partner honours idempotency keys, the external effect
    can be effectively once per job.
-   If it does not, duplicate effects are possible only around an
    interrupted attempt where the partner accepted the request but the
    queue did not commit success. Chaos and soak tests will measure this
    case. See [Q1](#q1-does-the-partner-support-idempotency-keys).

## 3. Main components and responsibilities

  -----------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- -----------------------------------
  HTTP API                            Validate submissions, create jobs,
                                      return job state, expose stats and
                                      operator actions

  PostgreSQL                          Persist jobs and attempt history;
                                      coordinate claims and leases

  Worker                              Claim one job, execute its handler,
                                      heartbeat, and record the outcome

  Job registry                        Map job names to handlers and
                                      per-type configuration

  Lease reaper                        Recover jobs whose worker lease has
                                      expired

  Partner client                      Call the mock partner with a
                                      timeout and stable idempotency key

  Operator                            Inspect dead jobs and request a
                                      manual retry
  -----------------------------------------------------------------------

### Typical job lifecycle

``` mermaid
sequenceDiagram
    autonumber
    participant Client
    participant API
    participant DB as PostgreSQL
    participant Worker
    participant Partner as Partner API

    Client->>API: POST /jobs
    API->>DB: INSERT job
    DB-->>API: committed job row
    API-->>Client: 201 Created + job

    Worker->>DB: Claim due job + create lease
    DB-->>Worker: job + lease token
    loop While handler is running
        Worker->>DB: Extend lease (heartbeat)
    end
    Worker->>Partner: Call with job ID as idempotency key
    Partner-->>Worker: Response
    Worker->>DB: Fenced success / retry / dead transition
    DB-->>Worker: Updated row, or zero rows if lease was lost
```

## 4. HTTP API

### 4.1 Submit a job --- `POST /jobs`

Example request:

``` http
POST /jobs
Content-Type: application/json
Idempotency-Key: invoice-8472-notification
```

``` json
{
  "name": "partner.call",
  "payload": {
    "customer_id": "cust_123",
    "action": "refresh"
  },
  "priority": 0,
  "run_at": "2026-12-14T10:00:00Z",
  "max_attempts": 5
}
```

  -----------------------------------------------------------------------
  Field                               Rules
  ----------------------------------- -----------------------------------
  `name`                              Must match a registered job type.
                                      Unknown names return `422`.

  `payload`                           Must be a JSON object. Maximum
                                      serialized size: 64 KB. Oversized
                                      payloads return `413`. Stored as
                                      `jsonb`.

  `priority`                          Integer from `-100` to `100`;
                                      default `0`. A higher number runs
                                      first.

  `run_at`                            Optional timezone-aware timestamp.
                                      Naive timestamps return `422`.
                                      Defaults to the database's current
                                      time. A past timestamp means
                                      "eligible immediately."

  `max_attempts`                      Optional integer from `1` to `20`.
                                      Defaults to the job type's
                                      configured value (5 by default).
                                      Crashed attempts count.
  -----------------------------------------------------------------------

`Idempotency-Key` is optional and must contain 1--200 characters when
supplied.

  -----------------------------------------------------------------------
  Situation                           Response
  ----------------------------------- -----------------------------------
  New job created                     `201 Created` with the job

  Same key and same request replayed  `200 OK` with the original job in
                                      its current state

  Same key reused with a different    `409 Conflict`
  request                             

  Unknown job type / invalid fields   `422 Unprocessable Entity`

  Payload exceeds 64 KB               `413 Payload Too Large`
  -----------------------------------------------------------------------

If no idempotency key is supplied, each request creates a new job. This
behaviour will be documented in the README.

### 4.2 Inspect a job --- `GET /jobs/{id}`

Returns:

-   `id`, `name`, `status`, `priority`, `run_at`
-   `attempts`, `max_attempts`, `payload`, `result`, `last_error`
-   `created_at`, `started_at`, `finished_at`
-   `attempt_history`: attempt number, worker ID, outcome, error, and
    timing information

Responses: - `404` when the UUID is valid but no job exists. - `422`
when the ID is malformed.

### 4.3 Queue health --- `GET /stats`

All metrics are computed in SQL and supported by indexes so this
endpoint stays inexpensive.

  -----------------------------------------------------------------------
  Section                             Values
  ----------------------------------- -----------------------------------
  `jobs_by_status`                    Counts for `queued`, `running`,
                                      `succeeded`, and `dead`

  `queue`                             `ready`, `scheduled`, and
                                      `oldest_ready_age_seconds`

  `running`                           Current running count and
                                      `expired_leases` not yet reaped

  `dead`                              Dead-job count and age of the
                                      oldest dead job

  `throughput`                        Successful jobs and failed attempts
                                      in the last 1 and 5 minutes

  `workers`                           Workers with a heartbeat in the
                                      last 30 seconds

  `status`                            `ok`, `degraded`, or `critical`,
                                      with explanatory reasons
  -----------------------------------------------------------------------

Definitions: - **Ready:** queued jobs whose `run_at` is due. -
**Scheduled:** queued jobs whose `run_at` is in the future. This
includes jobs waiting for retry backoff. - **Oldest ready age:** how
long the oldest currently-ready job has been waiting. This is the main
queue-lag indicator. - **Expired lease:** a running job whose lease
deadline has passed but which has not yet been reaped. - **Active
worker:** a worker whose last heartbeat was within 30 seconds.

Initial health rules: - No active workers while `ready > 0` →
`critical`. - Oldest ready age above the configured threshold →
`degraded`. - One or more dead jobs → `degraded`.

Thresholds will be configurable; exact SLO values remain an open
question.

### 4.4 Operator endpoints

These are additional endpoints proposed for v1, beyond the fixed
contract:

  -----------------------------------------------------------------------
  Endpoint                            Purpose
  ----------------------------------- -----------------------------------
  `GET /jobs?status=dead&limit=...`   List jobs by status so operators
                                      can find failed jobs

  `POST /jobs/{id}/retry`             Manually re-queue a `dead` job;
                                      reset `attempts` to 0 and preserve
                                      attempt history

  `GET /health`                       Liveness check and database
                                      connectivity check for Docker
                                      Compose and CI
  -----------------------------------------------------------------------

Manual retry is allowed only for jobs currently in `dead` state.

## 5. Data model

### 5.1 Tables and relationships

``` mermaid
erDiagram
    JOBS ||--o{ JOB_ATTEMPTS : has
    JOBS {
        uuid id PK
        text name
        jsonb payload
        smallint priority
        text status
        timestamptz run_at
        int attempts
        int max_attempts
        text idempotency_key UK
        text request_hash
        uuid lease_token
        text locked_by
        timestamptz lease_expires_at
        jsonb result
        text last_error
        timestamptz created_at
        timestamptz updated_at
        timestamptz started_at
        timestamptz finished_at
    }
    JOB_ATTEMPTS {
        uuid id PK
        uuid job_id FK
        int attempt_no
        text worker_id
        timestamptz started_at
        timestamptz finished_at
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

### 5.2 `jobs`

The `jobs` table is the source of truth. Important fields:

  -----------------------------------------------------------------------
  Field                               Meaning
  ----------------------------------- -----------------------------------
  `id`                                Server-generated UUID; stable
                                      identity of the job

  `name`, `payload`                   Registered handler name and its
                                      JSON input

  `priority`, `run_at`                Scheduling information

  `status`                            `queued`, `running`, `succeeded`,
                                      or `dead`

  `attempts`, `max_attempts`          Number of attempts used and the
                                      allowed maximum

  `idempotency_key`                   Optional client key for
                                      deduplicating submissions

  `request_hash`                      Hash of the canonical request, used
                                      to detect key reuse with different
                                      input

  `lease_token`                       New UUID for every claim; fences
                                      out stale workers

  `locked_by`                         Worker currently holding the lease

  `lease_expires_at`                  Database timestamp after which the
                                      claim is considered expired

  `result`, `last_error`              Handler result and most recent
                                      error

  timestamps                          Creation, update, start, and finish
                                      times
  -----------------------------------------------------------------------

### 5.3 `job_attempts`

Append-only history for debugging and audit. Each execution attempt
records its worker, start and finish times, outcome, and error. Lease
expiry is recorded as `lease_expired`.

### 5.4 `workers`

Tracks worker identity and liveness. A worker is considered active when
its heartbeat is no more than 30 seconds old.

### 5.5 Indexes and constraints

  -----------------------------------------------------------------------
  Index / constraint                  Why it exists
  ----------------------------------- -----------------------------------
  Unique partial index on             Makes submission deduplication safe
  `idempotency_key` where not null    under concurrency

  Partial index                       Helps workers find the next
  `(priority DESC, run_at, id)` where eligible job
  status is `queued`                  

  Partial index on `lease_expires_at` Helps the reaper find expired
  where status is `running`           leases

  Index on `(status, finished_at)`    Supports status and throughput
                                      statistics
  -----------------------------------------------------------------------

Checks: - `status` must be one of the four supported states. -
`attempts <= max_attempts`. - A `running` job must have non-null
`lease_token`, `locked_by`, and `lease_expires_at`.

**Dead jobs stay in `jobs` with `status = 'dead'`.** A separate
dead-letter table is intentionally not used.

### 5.6 Time source

All scheduling and lease comparisons use the **PostgreSQL clock**, not
worker-machine clocks. This avoids incorrect lease decisions caused by
clock skew between workers.

## 6. Worker execution and recovery

### 6.1 Claiming a job

A worker claims one due job in a short database transaction. The claim
increments the attempt count and creates a fresh lease token.

``` sql
UPDATE jobs
SET status = 'running',
    attempts = attempts + 1,
    lease_token = :new_uuid,
    locked_by = :worker_id,
    lease_expires_at = now() + :lease_interval,
    started_at = now()
WHERE id = (
    SELECT id
    FROM jobs
    WHERE status = 'queued'
      AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;
```

Why this works: - `FOR UPDATE SKIP LOCKED` allows multiple workers to
claim different rows without waiting on the same locked job. - The claim
and lease assignment happen atomically. - No long-running transaction is
held open while the handler runs. - Higher-priority ready jobs are
considered first; ties are ordered by `run_at`, then `id`.

### 6.2 Lease and heartbeat

Initial timing:

  Setting                                                     Value
  --------------------------------- -------------------------------
  Lease duration                                         30 seconds
  Heartbeat interval                                     10 seconds
  Reaper interval                     About 10 seconds, with jitter
  Default handler maximum runtime                        60 seconds
  Active-worker window for stats                         30 seconds

While the handler runs, the worker extends its lease every 10 seconds:

``` sql
UPDATE jobs
SET lease_expires_at = now() + interval '30 seconds'
WHERE id = :job_id
  AND status = 'running'
  AND lease_token = :lease_token;
```

If this update affects zero rows, the worker no longer owns the job. It
must stop trying to record an outcome and abandon the work as safely as
possible.

Heartbeats stop after the job type's maximum runtime. This ensures a
hung handler cannot keep a lease alive forever.

### 6.3 Reaping expired leases

Every worker periodically runs the reaper. There is no separate
singleton reaper process.

``` mermaid
flowchart TD
    A[Find running jobs with expired leases] --> B{Attempts reached max_attempts?}
    B -->|No| C[Record lease_expired attempt]
    C --> D[Move job to queued]
    D --> E[Set run_at using retry backoff]
    B -->|Yes| F[Record lease_expired attempt]
    F --> G[Move job to dead]
```

The reaper: 1. Finds `running` jobs where `lease_expires_at < now()`. 2.
Locks rows using a concurrency-safe `FOR UPDATE SKIP LOCKED` pattern. 3.
Appends a `lease_expired` attempt record. 4. If attempts remain, moves
the job back to `queued` and sets a future `run_at` using backoff. 5. If
the attempt limit has been reached, moves the job to `dead`.

Multiple workers may run the reaper safely because they skip rows locked
by another reaper transaction.

**A crash consumes an attempt.** This prevents a poison-pill job from
crashing workers forever without ever reaching its attempt limit.

### 6.4 Fencing: preventing stale workers from changing state

A worker receives a new random `lease_token` every time it claims a job.
Every completion, failure, or retry update must include that token:

``` sql
UPDATE jobs
SET status = 'succeeded',
    result = :result,
    finished_at = now()
WHERE id = :job_id
  AND status = 'running'
  AND lease_token = :lease_token;
```

If the update affects zero rows, the worker has been superseded or the
job is no longer running. Its result is discarded.

``` mermaid
sequenceDiagram
    participant A as Worker A (old)
    participant DB as PostgreSQL
    participant B as Worker B (new)

    A->>DB: Claim job with token A
    Note over A: A pauses / hangs
    Note over DB: Token A lease expires
    B->>DB: Reaper re-queues, then B claims with token B
    B->>DB: Complete WHERE lease_token = B
    DB-->>B: 1 row updated
    A->>DB: Late completion WHERE lease_token = A
    DB-->>A: 0 rows updated
    Note over DB: The stale worker cannot overwrite B's outcome
```

Fencing protects the **database outcome**. It cannot stop a stale
process from completing an external side effect after it has lost its
lease. That is why handlers must also be idempotent.

## 7. Retry policy and failure classification

### 7.1 Backoff

Use exponential backoff with full jitter:

\[ `\text{delay}`{=tex} =
U(0, `\min`{=tex}(`\text{cap}`{=tex}, `\text{base}`{=tex}
`\times 2`{=tex}\^{(`\text{attempt}`{=tex}-1)})) \]

Where: - `U(0, x)` is a uniformly random delay between zero and `x`. -
Base delay = 5 seconds. - Maximum delay (cap) = 15 minutes.

Jitter spreads retries over time so many failed jobs do not hit a
struggling partner at once.

If a `RetryableError` includes `retry_after` (for example, from an HTTP
`Retry-After` header), use that value as a **minimum** delay.

### 7.2 Failure classification

  -----------------------------------------------------------------------
  Failure                 Classification          Action
  ----------------------- ----------------------- -----------------------
  Network error or        Retryable               Retry with backoff
  connection reset                                

  Request timeout         Retryable               Retry with backoff

  Partner HTTP `5xx`      Retryable               Retry with backoff

  Partner HTTP `429`      Retryable               Retry; respect
                                                  `Retry-After`

  Other partner HTTP      Permanent               Move directly to `dead`
  `4xx`                                           

  `PermanentError` from   Permanent               Move directly to `dead`
  handler                                         

  `RetryableError` from   Retryable               Retry with backoff
  handler                                         

  Any unclassified        Retryable               Retry with backoff
  exception                                       

  Worker lease expires    Interrupted attempt     Reaper retries or marks
                                                  dead
  -----------------------------------------------------------------------

A retryable failure returns the job to `queued` with a future `run_at`.
A permanent failure moves it directly to `dead`. Any failure that
reaches `max_attempts` also moves the job to `dead`.

### 7.3 State transition summary

  Current state   Event                                   Next state
  --------------- --------------------------------------- -------------
  `queued`        Worker claims due job                   `running`
  `running`       Handler succeeds and lease is valid     `succeeded`
  `running`       Retryable failure and attempts remain   `queued`
  `running`       Permanent failure                       `dead`
  `running`       Lease expires and attempts remain       `queued`
  `running`       Lease expires at attempt limit          `dead`
  `dead`          Operator requests manual retry          `queued`

## 8. The example job: `partner.call`

The first registered job type calls the mock partner API.

1.  Validate the payload with a Pydantic model when the job is
    submitted.
2.  Resolve the registered `partner.call` handler.
3.  Call the partner with a hard client-side timeout shorter than the
    job's maximum runtime.
4.  Send the stable job ID as the partner idempotency key. Confirm the
    exact header or field with the mock partner.
5.  Classify the response using the retry rules in [Section
    7](#7-retry-policy-and-failure-classification).
6.  Store the partner response body in the job's `result` field.

The partner client is injected into the handler. Tests can therefore
use: - The real mock partner. - A fake that raises errors or simulates a
crash. - A fake that records every request and idempotency key.

## 9. Idempotent submission

Submission idempotency prevents a client retry from creating a second
job when the original response was lost.

### How it works

``` mermaid
flowchart TD
    A[POST /jobs with Idempotency-Key] --> B[Build canonical request hash]
    B --> C[INSERT ... ON CONFLICT DO NOTHING]
    C --> D{Was a row inserted?}
    D -->|Yes| E[Return 201 with new job]
    D -->|No| F[Load existing job for key]
    F --> G{Request hash matches?}
    G -->|Yes| H[Return 200 with original job]
    G -->|No| I[Return 409 Conflict]
```

Implementation approach:

``` sql
INSERT INTO jobs (...)
VALUES (...)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;
```

If no row is returned, load the existing row for that key and compare
its `request_hash` with the incoming request hash.

-   Same hash: return `200 OK` with the original job in its **current**
    state.
-   Different hash: return `409 Conflict`.
-   No key supplied: create a new job every time.

The unique partial index is the concurrency boundary. Do not implement
this as an application-level "check, then insert," because two
concurrent requests could both pass the check.

### What goes into the request hash?

SHA-256 of a canonical representation of:

`name`, `payload`, `priority`, `run_at`, and `max_attempts`.

Canonicalization must be deterministic: equivalent JSON objects should
produce the same serialized representation regardless of key order.
Defaults must be resolved consistently before hashing.

Keys are global rather than scoped by job name. They remain for as long
as their job rows remain. Retention is an open question.

### Two different idempotency keys

  -----------------------------------------------------------------------
  Key                     Used by                 Purpose
  ----------------------- ----------------------- -----------------------
  Client                  `POST /jobs`            Prevent duplicate job
  `Idempotency-Key`                               creation

  Job ID                  Handler → partner API   Make repeated handler
                                                  attempts safe
                                                  downstream
  -----------------------------------------------------------------------

These solve different problems and should not be confused.

## 10. Polling, shutdown, and worker lifecycle

### Polling

-   Workers poll about once per second while idle, with jitter.
-   After finishing a job, a worker immediately tries to claim another.
-   PostgreSQL remains the source of truth; no notification is required
    for correctness.
-   `LISTEN/NOTIFY` may be added later as a latency optimisation, but
    polling remains the fallback.

### Graceful shutdown

On `SIGTERM`: 1. Stop claiming new jobs. 2. Allow the current job to
finish within the configured grace period. 3. If it cannot finish, stop
heartbeating and let the lease expire. 4. Let the normal reaper path
recover the job.

There is deliberately no special "release job" operation during
shutdown. Reusing the ordinary lease-expiry path keeps recovery logic
consistent.

### Concurrency in v1

Each worker runs one job at a time. Increase throughput by running more
worker processes or containers. Multiple jobs per process may be
considered later.

## 11. How the design will be tested

The tests are intended to prove the guarantees, not merely exercise the
happy path.

  -----------------------------------------------------------------------
  Guarantee / behaviour               Test
  ----------------------------------- -----------------------------------
  No submitted job disappears         Submit N jobs, kill workers
                                      randomly, restart them, then verify
                                      every job ends in `succeeded` or
                                      `dead` after the system becomes
                                      quiet

  Exclusive claims                    Run N workers against M jobs
                                      without crashes; verify no job is
                                      processed concurrently by two valid
                                      lease holders

  Crash recovery                      `SIGKILL` a worker mid-job; verify
                                      lease expiry, a new attempt,
                                      incremented attempt count, and
                                      `lease_expired` history

  Fencing                             Pause Worker A past lease expiry,
                                      let Worker B claim and finish, then
                                      resume A; verify A cannot change
                                      the final database state

  Retry and backoff                   Fail a handler k times, then
                                      succeed; verify attempts and that
                                      retry times fall within jitter
                                      bounds

  Dead jobs and manual retry          Force a job to fail permanently or
                                      exhaust attempts; verify `dead`,
                                      then verify manual retry re-queues
                                      it and preserves history

  Submission idempotency              Send the same key concurrently (for
                                      example, 50 requests); verify one
                                      row. Reuse the key with a different
                                      body and verify `409`

  Partner delivery behaviour          Compare database state with the
                                      mock partner's request log; verify
                                      succeeded jobs were received and
                                      duplicates are explainable by
                                      interrupted attempts

  Stats correctness                   Seed known states and timestamps;
                                      compare every `/stats` field with
                                      expected SQL results
  -----------------------------------------------------------------------

### Chaos test

Use deterministic kill points: - Before the partner request. - During
the partner request. - After partner acceptance but before the database
success commit.

This makes the dangerous crash window reproducible.

### Soak test

Run thousands of jobs with several workers. Randomly `SIGKILL` workers
and have a supervisor restart them. Run a smaller version in CI and a
larger version manually.

### What the partner audit should prove

-   Every `succeeded` job was received by the mock at least once.
-   Every duplicate request is associated with an interrupted attempt.
-   No request exists for a job that was never created.
-   When partner idempotency is enabled, there is one external effect
    per job.

The mock's received-request log or a test wrapper must provide enough
evidence to check these statements.

## 12. Alternatives considered

  -----------------------------------------------------------------------
  Alternative                         Why it is not used in v1
  ----------------------------------- -----------------------------------
  Redis, RabbitMQ, or Kafka           The brief requires PostgreSQL only;
                                      another broker adds another system
                                      to operate

  `FOR UPDATE` without `SKIP LOCKED`  Workers can block behind the same
                                      top row and reduce throughput

  Optimistic claim with repeated      Creates avoidable contention and
  updates                             more complicated retry logic

  PostgreSQL advisory locks for job   Locks are tied to DB sessions and
  ownership                           can pin a connection for the full
                                      handler duration

  One long transaction per job        Holds a connection and snapshot
                                      open during slow external calls

  Lease without fencing token         A stale worker could overwrite the
                                      result of a newer attempt

  Separate dead-letter table          Moving a job between tables adds
                                      another state transition; a status
                                      in the same row is simpler

  Delete successful jobs              Breaks job lookup and the
                                      auditability requirement

  Automatic dedupe by payload hash    Two intentionally identical jobs
                                      may be legitimate; dedupe must be
                                      opt-in

  Client-generated job IDs            Adds collision and enumeration
                                      concerns; the idempotency key
                                      handles client retries

  `LISTEN/NOTIFY` as the only wake-up Notifications can be missed when no
  mechanism                           worker is listening

  Separate reaper process             Adds another process that can fail;
                                      every worker can safely run the
                                      reaper

  Exactly-once external execution     Cannot be guaranteed without
                                      downstream cooperation;
                                      at-least-once plus idempotent
                                      handlers is honest and recoverable
  -----------------------------------------------------------------------

## 13. Assumptions for v1

1.  One PostgreSQL instance with durable commits
    (`synchronous_commit = on`; normal durable `fsync` settings).
2.  Expected volume is thousands to low millions of jobs per day, not
    10,000 jobs per second.
3.  Payloads are small JSON objects, at most 64 KB. Large data is stored
    elsewhere and referenced by the payload.
4.  Handlers can be made idempotent, or the downstream system supports
    idempotency keys.
5.  There is no strict FIFO guarantee. Ready jobs are ordered by
    priority, then `run_at`, then ID; retries re-enter the queue.
6.  Priority applies only to ready jobs. A running low-priority job is
    not pre-empted.
7.  Authentication and multi-tenancy are outside v1 scope; the API is
    internal.
8.  PostgreSQL is the authoritative clock for leases and scheduling.
9.  Handlers have a known maximum runtime (60 seconds by default); the
    partner HTTP timeout is shorter.
10. The mock partner exposes a received-request log or can be wrapped by
    a test recorder.

## 14. Risks and limitations

  -----------------------------------------------------------------------
  Risk                    Impact                  Mitigation / follow-up
  ----------------------- ----------------------- -----------------------
  PostgreSQL is a single  Queue availability and  Use durable storage,
  point of failure        throughput depend on    backups, monitoring,
                          the database            and a recovery plan

  External side-effect    A partner action may    Downstream idempotency
  crash window            happen more than once   key; chaos tests

  High-churn updates      Table and index bloat   Monitor autovacuum,
                          can grow                tune it, and define
                                                  retention

  Handler cannot be       A blocked native or     Hard client timeouts,
  stopped safely          external call may       process isolation if
                          continue after lease    needed, fencing,
                          loss                    idempotent effects

  Incorrect timeout       A worker may lose its   Validate at startup:
  configuration           lease while             partner timeout \< max
                          legitimately running    runtime; heartbeat
                                                  interval (10s) much
                                                  less than lease (30s)

  Database clock jumps    Lease timing may be     Document as an
  during failover         affected                operational limitation
                                                  and monitor database
                                                  failover behaviour

  Priority starvation     Constant high-priority  Add priority aging if
                          traffic may             required
                          indefinitely delay      
                          low-priority work       

  Unbounded retention     Job and index storage   Agree on retention and
                          grows continuously      archival policy before
                                                  production scale
  -----------------------------------------------------------------------

A stale worker may still perform an external side effect after losing
its lease. Fencing prevents it from changing the queue's recorded state;
it does not reach into the partner service and undo or stop an
already-running request.

## 15. Designed for future changes

The following boundaries are intentionally kept small so later
requirements can be added without redesigning the whole service:

-   **Job registry:** each job type owns its handler and configuration
    (timeout, default attempts, backoff).
-   **Claim function:** one isolated claim implementation can later add
    per-type concurrency limits or rate limits.
-   **Injected partner client:** makes the handler testable and lets the
    integration change without rewriting queue logic.
-   **Central state definitions:** status values and transitions are
    defined consistently and enforced by database constraints.
-   **Alembic migrations:** schema changes are versioned and repeatable.
-   **Polling abstraction:** `LISTEN/NOTIFY` can be added as an
    optimisation without changing the durable queue model.

## 16. Technology stack

  -----------------------------------------------------------------------
  Layer                               Choice
  ----------------------------------- -----------------------------------
  Language                            Python 3.11

  HTTP API                            FastAPI

  Database                            PostgreSQL 15

  ORM / database access               SQLAlchemy 2 (synchronous engine
                                      for workers)

  Schema migrations                   Alembic

  Validation                          Pydantic

  Tests                               pytest with Docker-based
                                      integration tests

  Quality                             ruff and strict mypy; no inline
                                      suppressions

  Local environment                   Docker Compose
  -----------------------------------------------------------------------

`docker compose up` should bring up PostgreSQL, the migration step, the
API, one or more workers, and the mock partner.

## 17. Questions for the mentor / client

These questions are deliberately separated from the current design
decisions. The implementation can proceed using the assumptions above,
but answers may change configuration or scope.

### Partner integration

**Q1. Does the partner support idempotency keys?** - Which header or
request field should be used? - On a duplicate key, does it return the
original result or reject the request? - This determines whether the
partner effect can be effectively once per job.

**Q2. Can the mock partner expose received requests?** - Is there an
endpoint or log that chaos and soak tests can inspect? - If not, should
the tests record requests in an injected wrapper?

**Q3. Which failure modes does the mock produce?** - HTTP `5xx`, `429`,
timeouts, connection resets, and slow successes? - Which response codes
should be retryable versus permanent?

### Delivery semantics and operations

**Q4. Is at-least-once execution acceptable for all job types?** - The
design assumes yes, because the brief says jobs must not be lost. - Are
there job types where at-most-once behaviour is preferred, even if that
risks losing work (for example, sending an email)?

**Q5. How long should jobs and idempotency keys be retained?** - v1
keeps them indefinitely. - Should successful jobs expire after a defined
number of days?

**Q6. Should clients be able to cancel queued jobs?** - Not included in
v1. It can be added as an explicit state transition.

**Q7. Is priority starvation acceptable?** - Under continuous
high-priority traffic, low-priority jobs may wait indefinitely. - Should
the queue add priority aging?

**Q8. What scale and pickup latency should we target?** - Current
assumption: thousands to low millions of jobs per day and about 1--2
seconds of pickup latency. - Expected jobs per day, worker count,
payload size, and peak rate would help validate this.

**Q9. Is `run_at` a "not before" time or an exact delivery-time
promise?** - Current design treats it as "not before." A job runs at or
after that timestamp, never before.

**Q10. Who controls retry settings?** - v1 uses per-job-type defaults;
clients may override `max_attempts`. - Should base delay, cap, and
default attempts be configurable per type or per submission?

### API and service-level expectations

**Q11. Who may read a job by ID?** - Current assumption: internal API
with no authentication in v1. - Could payloads or results contain
sensitive information?

**Q12. What thresholds define healthy, degraded, and critical?** -
Current rules are starter defaults. - What queue lag, worker
availability, or dead-job count should trigger each status?

## Appendix A. Key terms

  -----------------------------------------------------------------------
  Term                                Plain-language meaning
  ----------------------------------- -----------------------------------
  Job                                 A unit of background work submitted
                                      by a client

  Worker                              A process that claims and executes
                                      jobs

  Attempt                             One execution try, including a try
                                      interrupted by a crash

  Lease                               A time-limited ownership claim on a
                                      running job

  Heartbeat                           A periodic update that extends the
                                      lease

  Reaper                              The process that finds expired
                                      leases and recovers those jobs

  Fencing token                       A unique token that proves which
                                      worker currently owns a job

  Zombie worker                       An old worker that continues
                                      running after its lease has been
                                      lost

  Idempotency                         Making repeated requests have the
                                      same effective result as one
                                      request

  Dead job                            A job that will not be retried
                                      automatically and needs inspection
                                      or manual retry

  Backoff                             Waiting longer before retrying a
                                      repeatedly failing operation
  -----------------------------------------------------------------------
