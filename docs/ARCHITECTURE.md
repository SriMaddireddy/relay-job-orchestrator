# Architecture and guarantees

## Transaction boundary

Each Store instance owns one SQLite connection. Use a separate instance in each
worker thread or process. WAL permits concurrent reads; BEGIN IMMEDIATE serializes
writers. A ten-second busy timeout bounds lock waiting. Admission and its event,
claim and its event, and completion/failure and its event commit atomically. SQLite
uses synchronous=FULL; guarantees still depend on the local filesystem and hardware.
Keep the database on local storage, not a shared network filesystem.

An idempotency key identifies canonical JSON payload plus max_attempts. An identical
submission returns its existing ID, including after success or failure; different
work raises Conflict. Keys are scoped to this single database. There is no tenant
authentication or expiration of keys. Payload and result JSON are limited to 64 KiB.

## State machine

Queued jobs eligible at `available` are claimed in timestamp/ID order. A claim
increments attempts and returns a fresh random ownership token with an expiry.
Heartbeats extend a live lease. Complete, fail and heartbeat require both the
matching token and an unexpired lease, even before a replacement worker claims it.
Thus an expired worker cannot overwrite a new result or resurrect finished work.
This is queue-state fencing, not fencing for an external system.

Explicit failures requeue with exponential delay: base_delay * 2^(attempt-1), capped
at one hour. There is no jitter yet. Attempts cannot exceed max_attempts (1..100).
The last failed attempt becomes dead. On the next claim, expired running jobs are
requeued immediately or marked dead if attempts are exhausted. No background
reaper is required; without a claimant, an expired job remains visibly running.
Failed jobs retain a truncated last error; ordered events retain transitions.

## Delivery and limits

Execution is at least once: a process can perform an external side effect and die
before acknowledging it. Consumers must deduplicate effects with the durable job
ID; tokens alone do not make an external action exactly once. Heartbeats are
caller-driven, so slow handlers must renew leases. Wall-clock expiry assumes a
reasonably stable host clock; clock jumps can delay or accelerate recovery.

SQLite is intentionally a single-host durability boundary, not a distributed
consensus system. There is no HA, database-loss recovery, remote API, authentication,
per-tenant fairness, cancellation, event retention, disk quota, poison-job redrive
or production deployment claim. Errors and payloads are stored verbatim within
size limits; do not submit secrets. The database and event log grow until an operator
archives them. The initial demo uses synthetic sums and injected failures only.

Observability currently consists of durable transition events and state counts
through the API/CLI. Latency histograms, queue-age metrics and operational alerts
remain work for the next bounded milestone. The current retry queue is polled;
there is no persistent worker supervisor. A CLI drain exiting with delayed work is
expected and documented, not evidence of eventual delivery without another run.

### Terminal event compaction

Operators can call `store.compact_events(keep_terminal=3)` during maintenance.
It returns the deleted event count and preserves at least one newest event per
terminal job. Active jobs are excluded in the same write transaction, and job
records are never removed, preserving admission idempotency. Compacted history
cannot reconstruct all prior attempts. Export needed audit history beforehand.
This does not erase payloads/results, bound total job count, or shrink SQLite files.
