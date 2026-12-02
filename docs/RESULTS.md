# Initial measurements: 2026-12-02

Command: `python -m scripts.benchmark --jobs 500`.
Managed cloud Linux 6.18.64 x86_64, glibc 2.41, Python 3.12.16,
SQLite 3.53.1, 9 reported logical CPUs. Temporary local filesystem; underlying
storage and contention from other workloads are not controlled.

| Configuration | Verified successes | Drain seconds | Jobs/second |
| --- | ---: | ---: | ---: |
| Single worker baseline | 500 | 0.050225 | 9955.30 |
| Four worker connections | 500 | 0.056265 | 8886.59 |

One sample per configuration. Admission is outside the timer. The timer includes
worker creation, claims, tiny sum handlers and durable completions; verification
of stored results and three events per job follows the timed section. All 1,000
results were checked. These short synthetic timings have substantial noise and do
not represent production capacity, steady-state latency or external side effects.
Four workers were slower in this sample: SQLite serializes writes and the handler
has effectively no computational work. No scaling improvement is claimed.
CI repeats the correctness assertions and uploads its own environment-specific
measurements; do not combine those timings with this sample.

`python -m scripts.demo` verified a process exit with code 17 after a durable claim,
second-attempt recovery after expiry, stale completion rejection, one successful
result (10), and one two-attempt dead-letter job. This is process-crash coverage,
not power-loss, filesystem-corruption or machine-failover testing.
