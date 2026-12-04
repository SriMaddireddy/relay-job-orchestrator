# Technical status

## 2026-12-02: initial durable engine milestone

AI-assisted implementation. Repository was confirmed empty before implementation;
no existing code or repository instructions were overwritten. Personal GitHub
identity SriMaddireddy and cloud Python execution were checked.

Delivered: transactional idempotent admission, competing claims, expiring tokens,
heartbeats, stale-owner rejection, exponential failure retries, bounded attempts,
dead-letter state, durable transition events, CLI and state counts. Dependencies:
Python standard library only. Reproduction commands are in README.md.

Validation executed in the managed cloud environment:

- `python -m unittest discover -v`: 14 tests passed, including concurrent
  claims/submissions, transaction rollback, lease renewal/fencing and reopen recovery.
- `python -m scripts.demo`: abrupt child exit, expiry/reclaim, stale completion
  rejection, retry and exhaustion passed.
- `python -m scripts.benchmark --jobs 500`: single-worker baseline and four-worker
  case each verified all 500 persisted results and transition counts.

The Verify Relay workflow checks Python 3.12 and 3.13 and uploads benchmark output.
Hosted CI status must be checked against the actual commit, not assumed from the
workflow file. See repository Actions for that evidence.

## Finite next scope before completion audit

1. Add a bounded supervised worker loop with graceful stopping and lease renewal,
   readiness/queue-age diagnostics, and actual multi-process restart coverage.
2. Add deterministic long-handler and concurrent failure/recovery scenarios; measure
   end-to-end latency and throughput against the single-worker baseline with enough
   repetitions to expose noise. Preserve explicit at-least-once effect semantics.
3. Finish the reproducible operational demo, CI audit, retained-storage policy and
   architecture/usage evidence. Resolve critical demonstrated defects, then stop.

Not required for this bounded single-host lab: Kubernetes, paid hosting, distributed
HA, arbitrary code execution, graphical dashboard, new databases, or feature parity
with production task queues. Event retention and worker lifecycle remain completion
blockers; the overall project is not declared complete by this first milestone.

## 2026-12-04: terminal event retention

AI-assisted change: Store.compact_events(keep_terminal=3) transactionally retains
only the newest N events for terminal jobs. Active histories, job records, results
and idempotency keys remain intact. Repeated compaction is idempotent. Python
unit suite: 16 distinct tests passed; crash/retry demo passed. Worker lifecycle
and broader operational audit remain outstanding. This addresses event-history
growth only; job payloads still accumulate and file space is not automatically
reclaimed. No full storage-bound or project-completion claim is made.
