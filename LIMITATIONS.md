# LIMITATIONS

What this system does **not** guarantee, how it can fail, and what we tested.
Read this together with `DESIGN.md` (why it is built this way) and `README.md` (how to run it).

## 1. The delivery guarantee

**Accepted jobs are never lost, and each job's handler runs _at least once_.**
It can run more than once. It is not exactly-once.

| Statement | Guaranteed? |
|---|---|
| A job accepted by `POST /jobs` (HTTP 201/200) is stored durably in PostgreSQL | Yes |
| A job whose worker crashes is run again | Yes (after the lease expires) |
| A job is never claimed by two workers at the same moment | Yes (`FOR UPDATE SKIP LOCKED`) |
| A job's _result_ is recorded only by the worker that currently owns it | Yes (lease-token fencing) |
| A job's handler runs exactly once | **No** |
| The real-world effect of a handler happens exactly once | **Only if the handler is idempotent** (section 2) |

### Why exactly-once is impossible here

A worker can do the real-world work (call the partner) and then die before it
records `succeeded` in the database. The database cannot know the work happened,
so after the lease expires the job runs again. The same thing happens if the
partner applies the action but its reply is lost. No design that talks to an
external system can close this gap; it can only make the repeat harmless.

## 2. What job authors must do (idempotency contract)

A handler **must be safe to run more than once for the same job**. Concretely:

1. **Send the job id as an idempotency key** to every downstream system. The id is
   identical on every retry and every redelivery. `partner_client.py` does this.
2. **Do not assume "it ran once."** Anything that runs before `complete()` can run again.
3. **Raise `PermanentError` only when retrying cannot help** (bad payload, 4xx).
   Raise `RetryableError` (or let an unexpected exception escape) for temporary problems.
4. **Set a network timeout on every outbound call.** The worker keeps a job's lease
   alive while the handler runs, so a handler that hangs forever hangs the job forever
   (see 4.1).
5. **Do not rely on ordering** between jobs (see 4.4).

`tests/test_chaos.py::test_without_partner_idempotency_duplicate_effects_happen`
shows what happens when rule 1 is broken: every job still succeeds, but the partner
applies some actions twice.

## 3. Failure scenarios

| Scenario | What happens | Tested? |
|---|---|---|
| Worker is `SIGKILL`ed while running a job | Lease expires (default 30 s), any worker's reaper requeues it, attempt is recorded as `lease_expired`. The crash **uses up one attempt**. | Yes: `test_chaos.py`, `test_soak.py` (real processes, real kills) |
| Worker dies after the partner applied the action, before `complete()` | Job runs again. Partner sees the same key and does not re-apply. | Yes (chaos: receipts show `applied == 1`) |
| Partner reply is lost (action applied, caller sees 503) | Job is retried with backoff; the key prevents a second effect. | Yes: `test_partner.py` |
| Partner returns 5xx, 429, or times out | `RetryableError`: requeued with exponential backoff and full jitter; `Retry-After` is used as a minimum. | Yes |
| Partner returns another 4xx | `PermanentError`: job goes straight to `dead`. | Yes |
| Retries run out (`attempts >= max_attempts`) | Job moves to `dead` and stays there until an operator retries it. | Yes |
| Worker is paused (GC, laptop sleep), lease expires, job is given to another worker, first worker wakes up | Its late `complete()`/`fail()` is rejected (wrong lease token). Its result is discarded. | Yes: `test_store.py`, `test_worker.py` |
| Two workers claim at the same time | Postgres row locks with `SKIP LOCKED`: each gets a different job. | Yes: 8 threads drain 50 jobs |
| Client retries `POST /jobs` with the same `Idempotency-Key` and body | Returns the original job (HTTP 200). One row exists. | Yes, including 10 concurrent submissions |
| Same `Idempotency-Key` with a different body | HTTP 409. | Yes |
| `SIGTERM` (e.g. `docker stop`) | The worker finishes its current job, then exits. | Yes: `test_worker_loop.py` |
| Worker is stopped longer than `stop_grace_period` (40 s) | Docker sends `SIGKILL`; treated as a crash (first row). | Covered by the crash tests |
| API process crashes after the insert commits but before the response | Client sees an error. **With** an `Idempotency-Key`, retrying is safe. **Without** one, the retry creates a second job. | Key path yes; keyless is by design |
| PostgreSQL restarts or the connection drops | Workers log the error and keep looping. A job whose `complete()` failed stays `running` until its lease expires, then runs again (at-least-once). | **Not tested** |
| All workers are down | Nothing runs, and **nothing is reaped** (the reaper lives inside workers). Expired `running` jobs are recovered when a worker returns. | Not tested |

## 4. Known limitations

### 4.1 A hung handler is never timed out
The heartbeat thread keeps the lease alive for as long as the worker process lives.
A handler that blocks forever (no timeout on a socket, an infinite loop) holds its job
`running` forever and occupies that worker. There is no maximum job runtime.
*Mitigation:* handlers must set their own timeouts (rule 4 above). A future fix is a
`max_runtime` after which the worker stops heartbeating.

### 4.2 A zombie handler keeps running after its lease is lost
If a worker loses its lease (long pause, database unreachable for longer than the
lease), the heartbeat thread notices and logs it, but **the handler is not interrupted**.
It may finish its side effect while another worker runs the same job. Fencing only
stops the stale worker from overwriting the _database_ result, not from affecting the
outside world. This is why handlers must be idempotent.

### 4.3 Crashes consume attempts
`attempts` increases when a job is claimed, so a worker crash counts as a failed
attempt. A job that repeatedly kills its worker is dead-lettered after
`max_attempts` instead of looping forever, but a burst of unrelated crashes (deploys,
out-of-memory kills) can also push healthy jobs toward `dead`.

### 4.4 Ordering and priority
- No ordering guarantee. Retries, multiple workers, and backoff reorder jobs.
- Claim order is strictly `priority DESC, run_at, id`. A steady stream of high-priority
  jobs can **starve** lower-priority jobs; there is no aging.
- `run_at` means "not before". The actual start is delayed by up to the poll interval
  (default 1 s) plus any wait for a free worker.

### 4.5 Idempotency keys
- Keys are global (not per client) and **never expire**. A key stays attached to its
  job for as long as the job row exists.
- Deduplication happens only at submission. A manual retry of a `dead` job re-runs the
  handler (which must be idempotent, section 2).
- A request without an `Idempotency-Key` is never deduplicated.

### 4.6 No retention or cleanup
Finished jobs, `job_attempts` rows, and `workers` rows are never deleted. The tables
grow forever. Each worker restart creates a new `workers` row (stale ones are ignored
by `/stats` after 30 s, but not removed).

### 4.7 No authentication or authorization
Anyone who can reach the API can submit jobs, read results, call
`POST /jobs/{id}/retry`, and read `/stats`. There is also no limit on payload or
result size beyond what PostgreSQL and the HTTP server allow.

### 4.8 Single PostgreSQL = single point of failure
PostgreSQL is the only infrastructure, by requirement. There is no replication or
failover. Durability is whatever the PostgreSQL configuration provides (default
`synchronous_commit = on`, data in the `pgdata` volume). The queue is as available
as that one database.

### 4.9 Throughput and latency
Workers poll (default every 1 s) rather than being notified (`LISTEN/NOTIFY` is not
used). Every claim, heartbeat, and completion is a database round trip, so throughput
is bounded by one PostgreSQL instance. The soak test (2,000 jobs, 6 workers, random
kills) finished in roughly 40-70 s on a development laptop, but that run includes test
overhead and is **not a benchmark**.

### 4.10 Job types are bound at runtime
A job whose `name` has no handler in the worker (for example after a handler is
removed) is dead-lettered as a permanent failure. Redeploy the handler, then retry the
dead jobs. The API rejects unknown names at submission only while
`app.state.job_types` is set.

## 5. What the tests do not cover

- **Test shortcuts.** The chaos and soak tests use a 2-second lease and set
  `run_at = now()` on retrying jobs to skip real backoff. Backoff has its own unit
  tests; the combination of real backoff and crashes is not exercised end to end.
- **Kinds of failure.** Tests kill processes. They do not simulate network partitions,
  a PostgreSQL crash or failover, a full disk, or clock jumps. (All lease and retry
  times use the database clock, never the worker's clock, which removes one class of
  clock problems.)
- **Mock partner.** The partner is our own simulation. It models errors, rate limits,
  slow replies, and lost responses, but a real partner can fail in other ways.
- **Scale.** Tested with up to 6 workers and a few thousand jobs.
- **Platform.** Tests were developed and run on Windows with Python 3.13; the Docker
  image uses Python 3.11 (the required version).