# Relay Job Orchestrator

A dependency-free Python job queue lab demonstrating durable admission, competing
workers, expiring leases, fenced acknowledgments, bounded retries and event history.
The initial milestone is a local SQLite engine and CLI, not a hosted service.

## Reproduce

Python 3.12 or 3.13 with SQLite; no package installation or paid service required.
From the repository root:

```sh
python -m unittest discover -v
python -m scripts.demo
python -m scripts.benchmark --jobs 500
python -m relay --db relay.db submit example '{"numbers":[2,3,5]}'
python -m relay --db relay.db drain
python -m relay --db relay.db metrics
```

`submit` prints the durable job ID. `show ID` prints its record and ordered events.
Run multiple `drain` processes against the same local database to compete for work.
Drain exits when no job is immediately ready; it does not wait for delayed retries.
Re-run it after the retry delay, or use the Store API for a long-lived dispatcher.
The only CLI handler sums a JSON `numbers` array. No shell commands, uploaded code,
network handlers or arbitrary tasks execute.

The demo abruptly exits a child process after claiming work, waits for lease expiry,
recovers the job, rejects its stale token, then exercises retry and dead-letter paths.
Every assertion must pass. The benchmark verifies every result and event count.

See [architecture and guarantees](docs/ARCHITECTURE.md),
[measured results](docs/RESULTS.md), and [milestone status](docs/STATUS.md).

## Attribution

Implemented and validated with OpenAI ChatGPT/Codex assistance. Commit timestamps
reflect actual work. This repository contains public technical material only.
