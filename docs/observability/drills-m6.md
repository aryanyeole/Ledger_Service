# M6 alert drills

Each alert drill injects one fault into the Compose stack and checks three things:

- the alerts it should raise fire within the worst-case bounds in [alerts.md](alerts.md), plus a margin;
- no other alert fires, apart from a listed set the fault can really cause;
- the alerts resolve after recovery.

Three drills cover D-022's chaos scenarios (worker down, Hikari pending connections, outbox age). Two more cover a dead letter and ledger drift (D-186).

**Every time on this page is an instrument check, not a measurement.** These times check the alerting setup; they
are not detection times. They aren't Measured numbers and aren't published as detection times (D-015, D-171); M8
measures detection time.

## Method

- **Stack:** `docker compose down -v` (wipes Postgres, Kafka and Prometheus together, D-028), `scripts\compose-build.ps1`
  from a clean tree, `docker compose up -d --wait`. Then the baseline below, then the drills, all from
  `scripts\drill-alert.ps1` (with `scripts\drill_load.py` for the Hikari load). The script writes every time and
  result in the sections below; none is copied by hand.
- **One API key per invocation:** the script recreates ledger-api once with a per-run key, before the first
  quiet-wait. A recreate can make LedgerApiDown go pending, so it never happens inside a drill.
- **Quiet-wait:** before each drill, `/api/v1/alerts` must list nothing, firing or pending.
- **Clock:** every timestamp is Prometheus's (D-171).
  - The **injection time** is `time()`, queried just before injecting.
  - A **firing time** is the first raw sample of `ALERTS{alertname=...,alertstate="firing"}` after the injection.
  - A **resolution time** is that alert's last firing sample.
  - Host timestamps and `activeAt` aren't used.
- **Bound:** each expected alert is checked against its worst case in alerts.md, measured from its own start point t0, plus a **10 s margin** (two evaluation intervals). The margin covers the time the injection command takes and the offset between rule groups. A miss fails the drill, and the rule isn't changed here.
  - A t0 can be the injection itself, a fixed time after the first authorize (the outbox row turning 60 s old, lag above 0 for 2 m), the first sample with `hikaricp_connections_pending > 0` for HikariPendingConnections (a range query over the drill window), or, for an SLO burn, the first 1 s step at which both of its recorded burn rates are past the threshold.
- **Expected and allowed alerts:** expected alerts must fire. Allowed alerts may fire, because the fault really causes them: for example, payments that settle late burn SLO-3, `settlement_timeliness`. After recovery, one range query, `max_over_time(ALERTS{alertstate="firing"}[window])`, fails the drill on any other alert that fired at any time in the window. In the three chaos drills it also fails on LedgerDrift, since drift must stay 0 during chaos.
- **Evidence per drill:** while the expected alerts fire, the script saves:
  - the full `/api/v1/alerts` response (`docs/evidence/m6-drill-<scenario>-alerts.json`);
  - a screenshot of the Ledger overview dashboard (D-184), taken by headless Edge as the anonymous Viewer (`docs/evidence/m6-drill-<scenario>.png`).
- **Order:** drift, dead letter, worker down, outbox age, Hikari pending. The two drills that fire nothing besides
  their own alert go first. Each chaos drill burns an SLO, and its 30 m slow-burn window has to clear before the next
  quiet-wait ends.

## Results

<!-- drill:baseline -->
### Baseline

Result: **PASS**. Times on Prometheus's clock: instrument check, not a measurement.

- Warm-up: 10 accounts, 30 balance reads, 30 rejected writes (400 x20, 404 x10).
- Workload: 2 deposits, 1 transfer, 5 payments of 10.00 with the worker running.
- Workload done at 2026-12-22T23:46:33.688Z; checked 120 s later.

Checks:

- PASS baseline: warm-up writes all have SLO-excluded statuses: 400 x20, 404 x10
- PASS baseline: workload payments settled: 5 of 5 SETTLED
- PASS baseline: no non-SLO alert firing 120 s after the workload: firing: none
- PASS baseline: ALERTS{alertstate="firing"} empty: 120 s after the workload
<!-- /drill:baseline -->

<!-- drill:worker-down -->
### 1. Worker down (chaos #1)

Result: **PASS**. Every time below is on Prometheus's clock: instrument check, not a measurement.

- **Fault:** `docker compose kill settlement-worker`, then 5 payments of 10.00 authorized
- **Injection time:** 2026-12-22T23:50:11.878Z (Prometheus `time()` just before injecting)
- First authorize at +0.4 s after the injection; payments a8ed97a4-e055-460f-ba2f-5e4c917a4606, 1e9aacec-4a95-466c-8e5b-5b2bde00152b, 2eced244-1784-4755-a6af-480a0a3b42e9, 51011297-78d2-4d2b-9ce3-0695af8c72e5, 507ebb79-3fef-4dca-9ec3-84c039a3e315.
- **Recovery:** `docker compose start settlement-worker`; the derived lag drains to 0 and the 5 payments reach SETTLED, at +196.2 s after the injection

| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |
|---|---|---|---|---|---|---|
| SettlementWorkerDown | expected | 2026-12-22T23:50:11.878Z (+0.0 s) | 5 + 5 + 5 + 30 = 45 s from the kill; 45.0 + 10 = 55.0 s | 2026-12-22T23:50:50.846Z (+39.0 s after t0) | yes | 2026-12-22T23:53:30.846Z (+2.8 s after recovery) |
| ReconciliationStale | expected | 2026-12-22T23:50:11.878Z (+0.0 s) | absent() branch, the series stale from the first failed scrape: 0 + 5 + 5 + 5 + 60 = 75 s from the kill; 75.0 + 10 = 85.0 s | 2026-12-22T23:51:20.846Z (+69.0 s after t0) | yes | 2026-12-22T23:53:30.846Z (+2.8 s after recovery) |
| SettlementLagNotDraining | expected | 2026-12-22T23:52:12.327Z (+120.4 s) | lag above 0 for 2 m from the first authorize, then 0 + 5 + 5 + 5 + 60 = 75 s; 75.0 + 10 = 85.0 s | 2026-12-22T23:53:15.846Z (+63.5 s after t0) | yes | 2026-12-22T23:53:35.846Z (+7.8 s after recovery) |
| SLOFastBurn{slo=settlement_timeliness} | allowed | | | did not fire | | |
| SLOSlowBurn{slo=settlement_timeliness} | allowed | | | did not fire | | |

Allowed, and why: the 5 payments settle minutes after authorize, past SLO-3's 30 s, and with few settlements in the windows both burn windows pass their thresholds (D-170).

Alerts with a firing sample between the injection and the end of the drill (range query): ``ReconciliationStale``, ``SettlementLagNotDraining``, ``SettlementWorkerDown``.

Checks:

- PASS worker-down: alerts JSON and screenshot saved: 3 alerts; 1920x2560 PNG
- PASS worker-down: the payments settled: 5 of 5 SETTLED
- PASS worker-down: derived lag drained to 0: ledger:settlement_lag:sum = 0
- PASS SettlementWorkerDown within bound: first firing sample +39.0 s after t0; bound 45.0 s + 10 s margin = 55.0 s
- PASS ReconciliationStale within bound: first firing sample +69.0 s after t0; bound 75.0 s + 10 s margin = 85.0 s
- PASS SettlementLagNotDraining within bound: first firing sample +63.5 s after t0; bound 75.0 s + 10 s margin = 85.0 s
- PASS SettlementWorkerDown stopped firing: last firing sample +2.8 s after recovery (deadline 60 s)
- PASS ReconciliationStale stopped firing: last firing sample +2.8 s after recovery (deadline 120 s)
- PASS SettlementLagNotDraining stopped firing: last firing sample +7.8 s after recovery (deadline 180 s)
- PASS worker-down: no alert outside the expected and allowed sets: fired in the window: ReconciliationStale, SettlementLagNotDraining, SettlementWorkerDown
- PASS worker-down: LedgerDrift never fired: range query over the drill window

`/api/v1/alerts` while firing, at 2026-12-22T23:53:21.827Z (excerpt; full response: `docs/evidence/m6-drill-worker-down-alerts.json`):

```json
{"labels": {"alertname": "ReconciliationStale", "severity": "warning"}, "state": "firing", "activeAt": "2026-12-22T23:50:20.846726402Z", "value": "1e+00"}
{"labels": {"alertname": "SettlementLagNotDraining", "severity": "critical"}, "state": "firing", "activeAt": "2026-12-22T23:52:15.846726402Z", "value": "5e+00"}
{"labels": {"alertname": "SettlementWorkerDown", "instance": "settlement-worker:8000", "job": "settlement-worker", "severity": "critical"}, "state": "firing", "activeAt": "2026-12-22T23:50:20.846726402Z", "value": "0e+00"}
```

![worker-down dashboard while firing](../evidence/m6-drill-worker-down.png)
<!-- /drill:worker-down -->

<!-- drill:hikari-pending -->
### 2. Hikari pending connections (chaos #2)

Result: **PASS**. Every time below is on Prometheus's clock: instrument check, not a measurement.

- **Fault:** a psql session as settlement_worker holds `SELECT ... FOR UPDATE` on one account while scripts\drill_load.py runs 3 x hikaricp_connections_max concurrent transfers from it
- **Injection time:** 2026-12-22T17:33:02.256Z (Prometheus `time()` just before injecting)
- **Re-evaluated** at 2026-12-22T23:43:30.826Z from Prometheus's retained data (`-Reevaluate`), without re-running the drill: the t0s, first and last firing samples and the window checks are recomputed over 2026-12-22T17:33:02.256Z to 2026-12-22T17:45:04.487Z (recovery + the longest resolve deadline + 60 s). Lines and checks marked (live run) are carried over from the run's own section; the alerts JSON and the screenshot are the run's own files.
- (live run) Lock holder backend pid 5961 on account 23; 1 backends blocked by it (pg_blocking_pids); load: 30 threads (pool max 10), started at +0.7 s after the injection.
- (live run) Load summary (drill_load.py): {"seconds": 69.1, "by_status": {"201": 1560, "503": 85}}.
- **Recovery:** `COMMIT` releases the lock; the load stops 10 s later, at +62.2 s after the injection

| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |
|---|---|---|---|---|---|---|
| HikariPendingConnections | expected | 2026-12-22T17:33:16.106Z (+13.8 s) | 5 + 30 = 35 s from the first sample with hikaricp_connections_pending > 0 (alerts.md); 35.0 + 10 = 45.0 s | 2026-12-22T17:33:50.846Z (+34.7 s after t0) | yes | 2026-12-22T17:34:15.846Z (+11.4 s after recovery) |
| SLOFastBurn{slo=write_availability} | expected | 2026-12-22T17:33:28.256Z (+26.0 s) | 15 s after both windows' burn rates pass 8.4 (t0: the first 1 s step where both recorded rates are above it); 15.0 + 10 = 25.0 s | 2026-12-22T17:33:30.846Z (+2.6 s after t0) | yes | 2026-12-22T17:38:55.846Z (+291.4 s after recovery) |
| SLOSlowBurn{slo=write_availability} | allowed | | | fired | | |
| SLOFastBurn{slo=write_latency} | allowed | | | did not fire | | |
| SLOSlowBurn{slo=write_latency} | allowed | | | fired | | |

Allowed, and why: the lock-timeout 503s are 5xx, so write_availability's slow burn passes too; transfers queued for a connection when the lock is released succeed late, which can burn write_latency (D-170).

Alerts with a firing sample between the injection and the end of the drill (range query): ``HikariPendingConnections``, ``SLOFastBurn{slo=write_availability}``, ``SLOSlowBurn{slo=write_availability}``, ``SLOSlowBurn{slo=write_latency}``.

Checks:

- PASS (live run) hikari-pending: requests blocked on the holder's backend (pg_blocking_pids, D-052): 1 backends blocked by pid 5961; pool max 10; load {"started": 30}
- PASS (live run) hikari-pending: alerts JSON and screenshot saved: 3 alerts; 1920x2560 PNG
- PASS hikari-pending: live-run facts carried over: 4 lines and checks (2 notes, 2 checks expected); capture time 2026-12-22T17:33:55.772Z
- PASS HikariPendingConnections within bound: first firing sample +34.7 s after t0; bound 35.0 s + 10 s margin = 45.0 s
- PASS SLOFastBurn{slo=write_availability} within bound: first firing sample +2.6 s after t0; bound 15.0 s + 10 s margin = 25.0 s
- PASS HikariPendingConnections stopped firing: last firing sample +11.4 s after recovery (deadline 60 s; no firing sample after it up to the window's end)
- PASS SLOFastBurn{slo=write_availability} stopped firing: last firing sample +291.4 s after recovery (deadline 600 s; no firing sample after it up to the window's end)
- PASS hikari-pending: no alert outside the expected and allowed sets: fired in the window: HikariPendingConnections, SLOFastBurn{slo=write_availability}, SLOSlowBurn{slo=write_availability}, SLOSlowBurn{slo=write_latency}
- PASS hikari-pending: LedgerDrift never fired: range query over the drill window

`/api/v1/alerts` while firing, at 2026-12-22T17:33:55.772Z (excerpt; full response: `docs/evidence/m6-drill-hikari-pending-alerts.json`):

```json
{"labels": {"alertname": "HikariPendingConnections", "application": "ledger-api", "instance": "ledger-api:8081", "job": "ledger-api", "pool": "HikariPool-1", "severity": "warning"}, "state": "firing", "activeAt": "2026-12-22T17:33:20.846726402Z", "value": "2.1e+01"}
{"labels": {"alertname": "SLOFastBurn", "severity": "critical", "slo": "write_availability"}, "state": "firing", "activeAt": "2026-12-22T17:33:30.846726402Z", "value": "8.540210163339436e+02"}
{"labels": {"alertname": "SLOSlowBurn", "severity": "warning", "slo": "write_availability"}, "state": "firing", "activeAt": "2026-12-22T17:33:30.846726402Z", "value": "8.540210163339436e+02"}
```

![hikari-pending dashboard while firing](../evidence/m6-drill-hikari-pending.png)
<!-- /drill:hikari-pending -->

<!-- drill:outbox-age -->
### 3. Outbox age (chaos #3)

Result: **PASS**. Every time below is on Prometheus's clock: instrument check, not a measurement.

- **Fault:** `docker compose stop kafka`, then 5 payments of 10.00 authorized
- **Injection time:** 2026-12-22T17:01:20.940Z (Prometheus `time()` just before injecting)
- First authorize at +1.6 s after the injection; payments 9ac4f88e-4c00-4a5a-b23c-062cf78d480c, c8d28600-18e8-4c26-be9e-754d81e8eb48, 68fa6c50-ee6e-4a01-a817-d57d05a52f20, f61f7635-9c95-4c8c-9f12-ee1b014cc821, 0874e337-944c-4709-ad0b-182bc47497f5.
- Services running after the outage: grafana, kafka, kafka-exporter, ledger-api, postgres, prometheus, redis, settlement-worker.
- **Recovery:** `docker compose start kafka`; the backlog drains and the 5 payments reach SETTLED, at +86.2 s after the injection

| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |
|---|---|---|---|---|---|---|
| OutboxBacklogOld | expected | 2026-12-22T17:02:22.506Z (+61.6 s) | the oldest row turns 60 s old 60 s after the first authorize, then 5 + 5 + 5 = 15 s; 15.0 + 10 = 25.0 s | 2026-12-22T17:02:35.846Z (+13.3 s after t0) | yes | 2026-12-22T17:03:00.846Z (+13.7 s after recovery) |
| KafkaExporterDown | allowed | | | fired | | |
| SLOFastBurn{slo=settlement_timeliness} | allowed | | | fired | | |
| SLOSlowBurn{slo=settlement_timeliness} | allowed | | | fired | | |

Allowed, and why: KafkaExporterDown if kafka-exporter's scrapes fail without a broker; the settlement_timeliness burns because the payments settle after the broker returns, past SLO-3's 30 s (D-170).

Alerts with a firing sample between the injection and the end of the drill (range query): ``KafkaExporterDown``, ``OutboxBacklogOld``, ``SLOFastBurn{slo=settlement_timeliness}``, ``SLOSlowBurn{slo=settlement_timeliness}``.

Checks:

- PASS outbox-age: alerts JSON and screenshot saved: 2 alerts; 1920x2560 PNG
- PASS outbox-age: the payments settled: 5 of 5 SETTLED
- PASS outbox-age: backlog drained: unpublished owned rows = 0
- PASS OutboxBacklogOld within bound: first firing sample +13.3 s after t0; bound 15.0 s + 10 s margin = 25.0 s
- PASS OutboxBacklogOld stopped firing: last firing sample +13.7 s after recovery (deadline 180 s)
- PASS outbox-age: no alert outside the expected and allowed sets: fired in the window: KafkaExporterDown, OutboxBacklogOld, SLOFastBurn{slo=settlement_timeliness}, SLOSlowBurn{slo=settlement_timeliness}
- PASS outbox-age: LedgerDrift never fired: range query over the drill window

`/api/v1/alerts` while firing, at 2026-12-22T17:02:41.082Z (excerpt; full response: `docs/evidence/m6-drill-outbox-age-alerts.json`):

```json
{"labels": {"alertname": "KafkaExporterDown", "instance": "kafka-exporter:9308", "job": "kafka-exporter", "severity": "warning"}, "state": "firing", "activeAt": "2026-12-22T17:01:25.846726402Z", "value": "0e+00"}
{"labels": {"alertname": "OutboxBacklogOld", "application": "ledger-api", "instance": "ledger-api:8081", "job": "ledger-api", "owned": "true", "severity": "critical", "topic": "ledger.payments.v1"}, "state": "firing", "activeAt": "2026-12-22T17:02:35.846726402Z", "value": "6.4670393e+01"}
```

![outbox-age dashboard while firing](../evidence/m6-drill-outbox-age.png)
<!-- /drill:outbox-age -->

<!-- drill:dead-letter -->
### 4. Dead letter

Result: **PASS**. Every time below is on Prometheus's clock: instrument check, not a measurement.

- **Fault:** one non-JSON value produced to `ledger.payments.v1` with kafka-console-producer in the kafka container (poison, dead-lettered on the first failure, D-107)
- **Injection time:** 2026-12-22T16:52:26.208Z (Prometheus `time()` just before injecting)
- Produced value `drill-poison-not-json-a8b7ae31` (no key, no headers).
- `settlement_dead_letters_total`: InvalidEvent=1.
- **Recovery:** none needed; the alert's first-appearance term (`unless ... offset 5m`) ends about 5 minutes after the counter series first appeared. The DLQ entry stays (dev stack), at +24.7 s after the injection

| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |
|---|---|---|---|---|---|---|
| DeadLetterProduced | expected | 2026-12-22T16:52:26.208Z (+0.0 s) | 0 + 5 + 5 = 10 s from the dead letter (the produce); 10.0 + 10 = 20.0 s | 2026-12-22T16:52:35.846Z (+9.6 s after t0) | yes | 2026-12-22T16:57:30.846Z (+280.0 s after recovery) |

Allowed, and why: none.

Alerts with a firing sample between the injection and the end of the drill (range query): ``DeadLetterProduced``.

Checks:

- PASS dead-letter: alerts JSON and screenshot saved: 1 alerts; 1920x2560 PNG
- PASS dead-letter: one dead letter counted: error_class=InvalidEvent: 1
- PASS DeadLetterProduced within bound: first firing sample +9.6 s after t0; bound 10.0 s + 10 s margin = 20.0 s
- PASS DeadLetterProduced stopped firing: last firing sample +280.0 s after recovery (deadline 330 s)
- PASS dead-letter: no alert outside the expected and allowed sets: fired in the window: DeadLetterProduced

`/api/v1/alerts` while firing, at 2026-12-22T16:52:41.227Z (excerpt; full response: `docs/evidence/m6-drill-dead-letter-alerts.json`):

```json
{"labels": {"alertname": "DeadLetterProduced", "error_class": "InvalidEvent", "instance": "settlement-worker:8000", "job": "settlement-worker", "severity": "critical"}, "state": "firing", "activeAt": "2026-12-22T16:52:35.846726402Z", "value": "1e+00"}
```

![dead-letter dashboard while firing](../evidence/m6-drill-dead-letter.png)
<!-- /drill:dead-letter -->

<!-- drill:drift -->
### 5. Drift (D-117's technique)

Result: **PASS**. Every time below is on Prometheus's clock: instrument check, not a measurement.

- **Fault:** as settlement_worker (a grant it holds, D-117), `UPDATE accounts SET balance = balance + 1.00` on the drill's own customer account, without an entry
- **Injection time:** 2026-12-22T23:48:34.273Z (Prometheus `time()` just before injecting)
- Account 17: balance 100.0000 before; one row updated (UPDATE ... RETURNING returned 1 row).
- Detecting run: as_of 2026-12-22T23:48:59.450688Z, drifted_accounts 1, duration_ms 4 (added to the bound).
- **Recovery:** the reverse UPDATE; the balance is back to its value before the drill, at +44.3 s after the injection

| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |
|---|---|---|---|---|---|---|
| LedgerDrift | expected | 2026-12-22T23:48:34.273Z (+0.0 s) | the next run: 60 + 5 + 5 + 5 = 75 s plus the detecting run's duration; 75.0 + 10 = 85.0 s | 2026-12-22T23:49:05.846Z (+31.6 s after t0) | yes | 2026-12-22T23:50:00.846Z (+42.3 s after recovery) |

Allowed, and why: none.

Alerts with a firing sample between the injection and the end of the drill (range query): ``LedgerDrift``.

Checks:

- PASS drift: alerts JSON and screenshot saved: 1 alerts; 1920x2560 PNG
- PASS drift: repaired: balance after the reverse UPDATE 100.0000, before the drill 100.0000
- PASS LedgerDrift within bound: first firing sample +31.6 s after t0; bound 75.0 s + 10 s margin = 85.0 s
- PASS LedgerDrift stopped firing: last firing sample +42.3 s after recovery (deadline 120 s)
- PASS drift: no alert outside the expected and allowed sets: fired in the window: LedgerDrift

`/api/v1/alerts` while firing, at 2026-12-22T23:49:11.650Z (excerpt; full response: `docs/evidence/m6-drill-drift-alerts.json`):

```json
{"labels": {"alertname": "LedgerDrift", "instance": "settlement-worker:8000", "job": "settlement-worker", "severity": "critical"}, "state": "firing", "activeAt": "2026-12-22T23:49:05.846726402Z", "value": "1e+00"}
```

![drift dashboard while firing](../evidence/m6-drill-drift.png)
<!-- /drill:drift -->
