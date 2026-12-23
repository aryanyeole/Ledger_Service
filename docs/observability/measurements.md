# Measurement queries

The three Measured-numbers rows in `docs/PROGRESS.md` that come from Prometheus are measured from the templates on
this page, not read off a dashboard panel (D-184). M8 and T15 run each template as **one instant query over the load
phase**; a ratio whose denominator comes from outside Prometheus publishes exact differences instead and reports the
template beside them (rules below; D-174). The Ledger overview dashboard (`infra/grafana/dashboards/ledger-overview.json`) draws the same templates with
`W = $__rate_interval`. `scripts\check_dashboard_static.py` fails if a panel's expression differs from its template,
and `scripts\check-dashboard.ps1` evaluates every template against the running stack.

## How to run a template

1. Note the load phase's start and end as Unix times, `t_start` and `t_end`, from the load tool's own log, and wait
   at least one scrape interval (5 s) after `t_end` before querying.
2. Replace `W` with the phase's duration in whole seconds, `t_end - t_start` (for example `[300s]`).
3. Send one instant query at the phase's end: `GET /api/v1/query?query=<template>&time=<t_end>`.
4. Record the template's name, `t_start`, `t_end`, `W` and the raw result next to the figure.

`rate(x[W])` at `t_end` is the average per-second rate over the phase. `histogram_quantile` of bucket rates gives the
same quantile as it would from bucket increases, because each rate is the matching increase divided by the same W.
A process restart inside the phase makes every figure approximate, and the phase is reported as such. The restart
loses whatever the process observed after its last scrape. `rate()` also counts a reset only when a sample drops,
so a counter that is back at its old value by the first scrape hides its reset, and each bucket of a histogram
catches or misses its reset independently (D-185). A quantile from such a phase can come from buckets that no
longer rise with `le`; Prometheus then returns the query with an info, "input to histogram_quantile needed to be
fixed for monotonicity". Record any info returned with the raw result.

Rules that apply to every row:

- **Interpolation.** `histogram_quantile` interpolates linearly inside a bucket (D-162). Report every quantile with
  the two bucket bounds it lies between, for example "p99 0.31 s (bucket 0.25–0.5 s)".
- **Top bucket.** A quantile that falls in the `+Inf` bucket comes back as the highest finite bound. That's 5 s for
  lock wait, which equals `lock_timeout` (D-050), and 1800 s for authorize → terminal. Report it as "≥ that bound",
  not as a measured value.
- **Extrapolation.** `increase()` extrapolates to the window's edges, so counts can come back fractional. Report them
  rounded to the nearest whole number.
- **Instances.** Each template sums over instances, so it holds with more than one API instance or worker.
- **Exact differences.** When a ratio's denominator comes from outside Prometheus (e.g. k6's count), use exact
  differences of the scraped samples bracketing a restart-free phase: increase() extrapolates to the window's edges
  and that error doesn't cancel against an exact denominator. Ratios built entirely from Prometheus series
  (histogram quantiles) use the templates.

## Account lock-wait p99 @ 10x by operation

Measured row: "Account lock-wait p99 @ 10x by operation (hot rows: EXTERNAL for deposits; ESCROW for authorize,
settle, release)" (D-023, D-163). Panel: "Account lock wait by operation".

This one expression covers Java's `authorize`, `deposit` and `transfer` and Python's `settle` and `release`. The two
histograms share D-162's buckets, and their operation values don't overlap.

```promql
# template: lock_wait_p99; panel: Account lock wait by operation
histogram_quantile(0.99, sum by (le, operation) (rate(ledger_db_lock_wait_seconds_bucket[W]) or rate(settlement_lock_wait_seconds_bucket[W])))
```

Timeouts are included. A timed-out wait is recorded with `outcome="timeout"` at about `lock_timeout`, so leaving it
out would understate p99. Report the timeout count beside each operation's p99:

```promql
# template: lock_wait_timeouts; panel: Account lock wait by operation
sum by (operation) (increase(ledger_db_lock_wait_seconds_count{outcome="timeout"}[W]) or increase(settlement_lock_wait_seconds_count{outcome="timeout"}[W]))
```

Also report how many waits each p99 is computed from. A p99 of fewer than 100 waits sits inside the top 1% of a
handful of samples, so state the count rather than leave it out.

```promql
# template: lock_wait_samples
sum by (operation) (increase(ledger_db_lock_wait_seconds_count[W]) or increase(settlement_lock_wait_seconds_count[W]))
```

## Authorize → settled p95

Measured row: "Authorize → settled p95". Panel: "Authorize → terminal and record duration by outcome".

```promql
# template: authorize_terminal_p95; panel: Authorize → terminal and record duration by outcome
histogram_quantile(0.95, sum by (le, outcome) (rate(settlement_authorize_to_terminal_seconds_bucket[W])))
```

The Measured figure is the series with `outcome="settled"`. That series has the same value as
`histogram_quantile(0.95, sum by (le) (rate(settlement_authorize_to_terminal_seconds_bucket{outcome="settled"}[W])))`.
The template keeps the outcome label so that the panel and the measurement run one expression. The `released`
series is reported beside it when it has samples.

The histogram observes a payment when it reaches its terminal state (D-182). Over a phase it counts payments that
*terminated* inside the phase. A payment authorized before the phase and settled during it counts; one authorized
during the phase and settled after it doesn't. Report the backlog left at `t_end` (`ledger:settlement_lag:sum`)
beside the figure. A backlog that grew during the phase means the p95 leaves out the payments still waiting, which
are the slowest.

## Idempotency cache hit rate under replay load

Measured row: "Idempotency cache hit rate under replay load".

**Figure = hits ÷ replays sent.** A replay is a request that repeats an idempotency key the load tool has already
sent. Only replays can hit, and a fresh key can't, so dividing by all reads would make the figure move with the
request mix rather than with the cache.

- **Numerator, from Prometheus, exact (D-174):** the difference of `ledger_idempotency_cache_read_total{result="hit"}`,
  summed over instances, between the last scrape before `t_start` and the first scrape after `t_end`. First check
  that `process_start_time_seconds{job="ledger-api"}` is the same at both scrapes: a restart inside the phase leaves
  no exact difference, and the phase isn't published. The template below, run as one instant query at `t_end`, is
  reported beside it. A gap above 2% between the two flags the run for investigation instead of publishing it.

  ```promql
  # template: idempotency_hits
  sum(increase(ledger_idempotency_cache_read_total{result="hit"}[W]))
  ```

- **Denominator, from k6:** the number of replay requests k6 sent during the phase, taken from k6's end-of-test
  summary. The load script counts replays in its own counter, and the report names that counter.
- **Reported with:** the miss, bypass, mismatch and unparseable counts over the same phase, as exact differences
  with this template beside them. One Redis timeout bypasses Redis for a whole wave of requests (D-137's 1 s bypass,
  D-150), so a low figure has to show whether it came from misses or from bypass windows. Mismatch and unparseable
  must be 0: either is a defect.

  ```promql
  # template: idempotency_other_results
  sum by (result) (increase(ledger_idempotency_cache_read_total{result=~"miss|bypass|mismatch|unparseable"}[W]))
  ```

The **Idempotency fast path** panel shows a different quantity: the read hit ratio, hits ÷ all reads
(`sum(rate(ledger_idempotency_cache_read_total{result="hit"}[$__rate_interval])) / sum(rate(ledger_idempotency_cache_read_total[$__rate_interval]))`).
Every fresh key is a read that can't hit, so that ratio isn't the Measured figure and isn't reported as one.
