# Alerts

Prometheus alerting rules in `infra/prometheus/rules/alerts.yml`, over recording rules in `recording.yml` and
`slo.yml` (D-169, D-170, D-171). There is no Alertmanager. An alert has **fired** when `/api/v1/alerts` shows it
firing and an `ALERTS{alertstate="firing"}` series exists for it. Nobody is notified; that isn't a claim this
project makes (04 §5).

Every alert has promtool cases where it fires and where it must not (`infra/prometheus/tests/`; CI job
`observability`). Each alert's key guard is shown red by `scripts\rules-mutations.ps1`. `scripts\rules-check.ps1`
confirms against the running stack that every rule group loads cleanly and that every metric a rule names exists.

The Ledger overview dashboard (`infra/grafana/dashboards/ledger-overview.json`, D-184) draws these recording rules beside the
alerts. The Measured numbers taken from Prometheus are measured from the templates in `measurements.md`, not from a panel.

## Detection bound

M6 publishes no detection time (D-015, D-171). It states each alert's worst case as a design property, in seconds
from **t0**, the moment the condition holds in the system (for example, the oldest unpublished row turns 60 s old).
The bound adds:

- **Signal**: how stale the value can be when it's scraped. This is 0 for a value computed at scrape time or at the
  event (a counter, a Micrometer gauge, the exporter's offsets). For a sampler or a reconciliation run, it's that
  component's interval.
- **5 s scrape**: the value waits up to one scrape interval to be collected.
- **5 s evaluation**: the rule waits up to one evaluation interval.
- **+5 s recording**: added where the alert reads a recording rule. That rule is evaluated separately, every 5 s.
- **for:**: once the condition is true at an evaluation the alert is pending, and it fires at the first evaluation
  at which it has been pending for at least `for:`.

Every alerting rule, and every recording rule an alert reads, evaluates every 5 s (`prometheus.yml`). The 7-day SLO
rules (`slo:error_ratio:rate7d`, `slo:burn_rate:rate7d`, `slo:error_budget_remaining:ratio7d`) evaluate every 60 s in
their own group, `slo-7d`. **No alert depends on the 60 s group.**

| Alert | Severity | Expression | for: | Signal (source, update interval) | Worst case after t0 |
|---|---|---|---|---|---|
| SettlementWorkerDown | critical | `up{job="settlement-worker"} == 0` | 30s | The scrape itself; a hung target fails at `scrape_timeout`, 5 s | 5 + 5 + 5 + 30 = **45 s** |
| LedgerApiDown | critical | `up{job="ledger-api"} == 0` | 30s | Same as above, 5 s | **45 s** |
| KafkaExporterDown | warning | `up{job="kafka-exporter"} == 0` | 30s | Same as above, 5 s | **45 s** |
| HikariPendingConnections | warning | `hikaricp_connections_pending > 0` | 30s | Hikari pool gauge, read at scrape, 0 s | 0 + 5 + 5 + 30 = **40 s**; measured from the first scrape sample with `hikaricp_connections_pending > 0`, whose timestamp already includes the scrape term, 5 + 30 = **35 s** |
| OutboxBacklogOld | critical | `ledger_outbox_oldest_unpublished_age_seconds{owned="true"} > 60` | — | Outbox backlog sampler (D-164), 5 s | 5 + 5 + 5 = **15 s** after the oldest row turns 60 s old |
| OutboxSamplerStale | warning | `time() - ledger_outbox_backlog_sampled_seconds > 30` | 15s | The sampler's last-success time on the app's wall clock, updated every 5 s | 5 + 5 + 5 + 15 = **30 s** after the last success turns 30 s old |
| OutboxUnownedTopicRows | warning | `ledger_outbox_unpublished_rows{owned="false"} > 0` | — | Outbox backlog sampler, 5 s | 5 + 5 + 5 = **15 s** |
| SettlementLagNotDraining | critical | `min_over_time(ledger:settlement_lag:sum[2m]) > 0 and ledger:settlement_lag:sum >= max_over_time(ledger:settlement_lag:sum[2m])` | 1m | kafka-exporter's offsets, fetched at scrape (D-166), 0 s; via the derived-lag recording rules | 0 + 5 + 5 + 5 + 60 = **75 s** after lag has been above 0 for 2 m without falling below its maximum |
| DeadLetterProduced | critical | `increase(settlement_dead_letters_total[5m]) > 0 or (settlement_dead_letters_total unless settlement_dead_letters_total offset 5m)` | — | Worker counter, incremented at the DLQ ack, 0 s | 0 + 5 + 5 = **10 s** |
| DeadlockDetected | warning | `increase(ledger_db_deadlocks_total[5m]) > 0 or increase(settlement_retries_total{sqlstate="40P01"}[5m]) > 0 or (settlement_retries_total{sqlstate="40P01"} unless settlement_retries_total{sqlstate="40P01"} offset 5m)` | — | API and worker counters, incremented at the 40P01, 0 s | **10 s** |
| LedgerDrift | critical | `(ledger_drift_accounts > 0 or ledger_entries_global_sum != 0 or ledger_escrow_drift_amount != 0) and on (instance, job) (ledger:reconciliation_fresh:bool == 1)` | — | Reconciliation run (D-114, D-165), every 60 s plus the run's own duration; freshness via a recording rule | 60 + 5 + 5 + 5 = **75 s** plus one run's duration |
| ReconciliationStale | warning | `absent(ledger_reconciliation_interval_seconds) or min(time() - (ledger_reconciliation_last_completed_timestamp_seconds > on (instance, job) process_start_time_seconds or on (instance, job) process_start_time_seconds or ledger_reconciliation_last_completed_timestamp_seconds) and on (instance, job) ledger_reconciliation_interval_seconds) > 1.5 * max(ledger:reconciliation_freshness_bound:seconds)` | 1m | The newest run's completion timestamp, or the worker's process start if it hasn't completed a run since; Prometheus computes the wait itself, 0 s; the bound via a recording rule | 0 + 5 + 5 + 5 + 60 = **75 s** after no run has completed for 3 × max(lease TTL, interval) (180 s in Compose) |
| OldestAuthorizedPaymentAge | warning | `ledger_oldest_authorized_payment_age_seconds > 300 and on (instance, job) (ledger:reconciliation_fresh:bool == 1)` | — | Reconciliation run, every 60 s plus its duration; freshness via a recording rule | 60 + 5 + 5 + 5 = **75 s** plus one run's duration, after the payment turns 300 s old |
| BalanceInvalidationFailingWorker | warning | `sum by (instance, job) (rate(settlement_balance_invalidations_total{result="failed"}[5m])) / sum by (instance, job) (rate(settlement_balance_invalidations_total[5m])) > 0.5 and sum by (instance, job) (increase(settlement_balance_invalidations_total[5m])) >= 20` | 1m | Worker counters, 0 s | 0 + 5 + 5 + 60 = **70 s** after the 5 m failure ratio passes 0.5 with at least 20 invalidations in the window |
| BalanceInvalidationFailingApi | warning | the same on `ledger_balance_cache_invalidation_total`, with the same 20-invalidation minimum | 1m | API counters, 0 s | **70 s** |
| SLOFastBurn | critical | `slo:burn_rate:rate1h > 8.4 and on (slo) slo:burn_rate:rate5m > 8.4` | — | HTTP request metrics and the settlement histogram, recorded at the event, 0 s; via the `slo` group's recording rules | 0 + 5 + 5 + 5 = **15 s** after both windows' burn rates pass 8.4 |
| SLOSlowBurn | warning | `slo:burn_rate:rate6h > 2.8 and on (slo) slo:burn_rate:rate30m > 2.8` | — | As above, 0 s | **15 s** after both windows' burn rates pass 2.8 |

Notes:

- **Lag** alerts read D-166's derived lag (`ledger:settlement_lag:partition`). They never read the raw
  `kafka_consumergroup_lag`, which is −1 on a partition with no committed offset.
- **Freshness** (D-165): drift and the oldest-AUTHORIZED age count only from an instance whose last completed run
  is newer than 2 × max(lease TTL, interval). `ReconciliationStale` is cluster-wide: under the lease only the holder
  completes runs, so it reads the newest run, against 3 × max(lease TTL, interval). A worker that hasn't completed a run since it
  started exports 0; its wait counts from `process_start_time_seconds`, so a restart doesn't go pending at once and
  race its first run. A worker with reconciliation
  disabled exports no interval gauge, so `absent()` catches "never enabled", and also a worker that is down.
- **Reconciler cadence** (D-187): in the every-tick range (lease TTL ≤ interval − 1000 ms; Compose runs 55 000 against
  60 000), the holder runs on every tick, so the LedgerDrift and OldestAuthorizedPaymentAge bounds above hold as written.
  In the lease-paced range (TTL ≥ 2 × interval), runs are up to TTL + interval apart, so those bounds become
  TTL + interval + 15 s plus one run's duration. Both stay inside the 2 × max(lease TTL, interval) freshness bound:
  every-tick always (D-144's floor keeps a run shorter than the TTL), lease-paced for any run shorter than TTL − interval.
- **Counters created on first use** (`settlement_dead_letters_total`, `settlement_retries_total`) start at 1, so
  `increase()` can't see their first event. The `unless … offset 5m` term fires for the 5 minutes after a series
  first appears.
- **Invalidation ratios**: sent and failed are exclusive outcomes, so the ratio is failed / (sent + failed). With no
  invalidations the ratio is 0 / 0 = NaN, which never compares true. Both alerts also need at least 20
  invalidations in the 5 m window. An invalidation sent while no Redis connection exists returns at once and counts
  as failed (D-137), so a few writes right after a start can all fail without the cache failing. T11's live check
  saw this on ledger-api: 7 of 7 failed inside the two 1 s bypass windows after its first two connect attempts
  failed. The worker's failed series is created on its first failure, which `increase()` doesn't count, so a
  worker whose first failures start the series fires from its 21st failure.

## SLOs across restarts

The SLO rules (`slo.yml`) compute each error ratio from counter rates. Prometheus counts a counter reset only when a
sample drops, so a restart can hide one (D-185, BUG-030):

- **A hidden reset.** A restarted process whose counter is back at its previous value by the first scrape (5 s)
  looks like a counter that never reset. `rate()` loses that series' previous value.
- **Count and bucket separately.** A histogram's count and its good bucket (`le="0.25"` for SLO-2, `le="30.0"` for
  SLO-3) miss or catch their resets independently:
  - **Count's reset missed, bucket's caught:** bad events (count − good) are undercounted, and the unclamped error
    ratio can go negative. BUG-030 saw −0.444 over 7 days and a 6 h burn rate of −100 on the dev stack.
  - **Bucket's reset missed, count's caught:** bad events are overcounted by the old process's good count. The ratio
    stays in [0, 1] (a bucket's increase is never negative), but it reads high.
- **The bound.** Either error is at most the requests the restarted instance served before its first scrape. At a
  steady rate that moves a 5 m burn rate by about 1.7 (5 s of 300 s, against a 1% budget), less over the longer
  windows. Neither burn alert can cross its threshold on that alone: `slo_resets_test.yml` shows both directions at
  60 requests a minute with every output in range and no burn alert.
- **Burst-only traffic** (the dev stack: a smoke's few requests, then nothing) has no steady rate to bound the error
  against. After a restart a burn alert can fire when nothing was slow (a missed bucket reset) or stay quiet when
  something was (a missed count reset). The hidden reset has destroyed the information, so no rule over these
  samples can tell.
- **The clamps.** Every error ratio is clamped to [0, 1], every burn rate to ≥ 0 and the 7-day budget remaining to
  ≤ 1, so the outputs are always possible but approximate after a restart. Only the lower clamps on SLO-2 and SLO-3
  can be reached; the others stay as guards.

The exact fix is Prometheus's start-timestamp zero ingestion (`created-timestamp-zero-ingestion`, experimental in
3.13.7), which writes a 0 at each series' start time so that `rate()` sees every reset. It isn't enabled, because it
doesn't reach ledger-api's histograms today: client_java 1.7.0 writes `created_timestamp` over protobuf only for
counters (open issue in PROGRESS).

## Clocks

Staleness alerts compare an app's wall clock with Prometheus's `time()`:

- `OutboxSamplerStale` reads `ledger_outbox_backlog_sampled_seconds`;
- `ReconciliationStale` and the freshness rules read `ledger_reconciliation_last_completed_timestamp_seconds`.

In Compose, the apps and Prometheus run in Docker Desktop's one VM, so this is one clock. The clocks differ only for
a tool run on the Windows host, whose clock can drift from the VM's.

Drills (T14) therefore keep every timestamp on Prometheus's clock (D-171):

- **Injection time**: Prometheus's `time()`, queried just before injecting.
- **Firing time**: the timestamp of the alert's first `ALERTS{alertstate="firing"}` sample.

Host timestamps aren't used, and neither is `activeAt`, which marks when pending began, not firing. M8 measures
detection time; M6 doesn't publish one.

The drill procedure, the expected and allowed sets and each drill's results are in
[drills-m6.md](drills-m6.md) (D-186).
