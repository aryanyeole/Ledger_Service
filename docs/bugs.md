# Bug Log

> D-016. Every real defect found while building, testing, or running drills — opened when found, closed when fixed.
> This file is the only source for any "debugged / found / traced" claim.
>
> **Not bugs:** designed-in behavior doing its job — a negative control failing as intended (D-017), dedup catching a Kafka redelivery, the trigger rejecting an unbalanced insert in its proof test, a chaos drill behaving as predicted.

## Rules

1. Open the entry **when the defect is observed, before the fix**. Symptom and detection are written from what was seen, not reconstructed later.
2. An entry is **fixed** only when it has a fix commit and a regression test that was shown failing before the fix and passing after.
3. Never rewrite Symptom or How detected after the fact. Append corrections under Notes.
4. Numbers (counts, durations) only if measured, and say how they were measured.
5. Timestamps are America/Phoenix.

## Index

| ID | Found | Milestone | Title | Property / invariant | Status | Fix commit |
|---|---|---|---|---|---|---|
| BUG-001 | 2026-10-13 17:36 | M2 | Never-log-the-key test fails whenever an earlier test in its class fails | none (component: ledger-api tests) | fixed | ccbff46 |
| BUG-002 | 2026-10-13 18:12 | M2 | Shared EXTERNAL fixture adds order-dependent failures to UnbalancedTransactionRejectedTest's failing-first run | none (component: ledger-api tests) | fixed | 82b29b9 (PR #16) |
| BUG-003 | 2026-10-14 13:26 | M2 | Concurrency harness produces too little overlap on GitHub runners | P2 proof evidence (component: ledger-api tests) | fixed | aaf2e1a (PR #22) |
| BUG-004 | 2026-10-19 19:45 | M3 | OutboxRedeliveryTest case 2 depends on an earlier test having opened the producer's leader connection | P3 proof evidence, D-099 (component: ledger-api tests) | fixed | e1aa6dc (PR #32) |
| BUG-005 | 2026-10-19 23:25 | M3 | OppositeTransfersNoDeadlockTest misses the D-067 server-overlap floor on CI | P2 proof evidence, D-067 (component: ledger-api tests) | fixed | c54fae3 (PR #37) |
| BUG-006 | 2026-10-20 00:18 | M3 | KafkaTopicReader finds no partitions for a topic created moments earlier | none (component: ledger-api tests) | fixed | 0eef4b2 (PR #38) |
| BUG-007 | 2026-10-28 19:22 | M4 | A dead letter whose envelope parsed but failed a later check carries no dlq.event_id | D-111 (component: settlement-worker) | fixed | da44581 (PR #52) |
| BUG-008 | 2026-11-02 11:53 | M4 | Retry-in-place scenario (b)–(d) reads the log before the committed offset, so a correct dead letter can fail its not-past check | none (component: settlement-worker tests; the test's evidence for invariant 6) | fixed | 3ed04ce (PR #55) |
| BUG-009 | 2026-11-02 13:37 | M4 | The worker stacks' Kafka startup wait reports a started broker as not started, long after its 90 s timeout | none (component: settlement-worker tests, `support/stack.py`) | fixed | 7562fc0 (PR #56) |
| BUG-010 | 2026-11-02 13:37 | M4 | A Kafka container whose startup wait fails is never stopped | none (component: settlement-worker tests, `support/stack.py`) | fixed | 7562fc0 (PR #56) |
| BUG-011 | 2026-11-02 16:12 | M4 | Failure-mode setups that publish until a payment lands on a chosen partition give up after a fixed 12 or 15 tries, so a correct run fails about 0.7% of the time | none (component: settlement-worker tests) | fixed | 873c84e (PR #57) |
| BUG-012 | 2026-11-02 18:51 | M4 | ledger-api's startup hung after "Root WebApplicationContext: initialization completed", before Flyway's first database line, through a 120 s health wait | none observed (component: ledger-api startup; seen through the settlement-worker test stack) | fixed | 5d7e331 (PR #59) |
| BUG-013 | 2026-11-03 19:23 | M4 | CheckThenInsertIdempotencyTest's round produced one transfer on CI, so the D-017 control failed its overlap check against a correct system | P2 proof evidence, D-067 (component: ledger-api tests) | fixed | c1aaf55 (PR #64) |
| BUG-014 | 2026-11-16 15:33 | M5 | ConcurrentIdempotentPaymentTest misses its D-106 server-overlap floor on CI | P2 proof evidence, D-067/D-106 (component: ledger-api tests) | fixed | d71035f (PR #70) |
| BUG-015 | 2026-11-16 17:44 | M5 | CheckThenInsertIdempotencyTest's BUG-013 regression test counted one server arrival, not two, on main | P2 proof evidence, D-133 (component: ledger-api tests, `ServerArrivals`) | fixed | 5038914 (PR #71) |
| BUG-016 | 2026-11-16 19:05 | M5 | RedisClientSmokeTest's context fails to start: the test Redis's empty check times out connecting | none (component: ledger-api tests, `RedisTestcontainersConfiguration`) | fixed | 3c3ea3a (PR #72) |
| BUG-017 | 2026-11-22 22:15 | M5 | The cache benchmark's mode-A validity rule invalidated a run for 13 API invalidation failures made during k6 setup | none (component: cache benchmark runner, `scripts/bench-cache.ps1`) | fixed | ec2d53f (PR #87) |
| BUG-018 | 2026-12-05 13:30 | M5 | The cache benchmark's evidence files can't give two of the report's §8.7 metrics: the judged-only hit rate and stale hits by account role | none (component: cache benchmark, `infra/k6/cache-benchmark.js`) | fixed | 3bac53f (PR #89) |
| BUG-019 | 2026-12-06 18:28 | M6 | A malformed X-Api-Key header line is logged verbatim by Tomcat, key included | D-049 (component: ledger-api) | fixed | 230b86f (PR #93) |
| BUG-020 | 2026-12-07 13:25 | M6 | A worker that can't reach the broker at startup never closes its Kafka consumer, and aiokafka logs an error about it | none (component: settlement-worker) | fixed | bb5587e (PR #96) |
| BUG-021 | 2026-12-07 14:16 | M6 | A running worker told to stop while the broker doesn't answer takes 40 s to exit | none (component: settlement-worker) | fixed | 9a23381 (PR #96) |
| BUG-022 | 2026-12-07 14:15 | M6 | A malformed KAFKA_BOOTSTRAP_SERVERS crashes the worker with exit 1 instead of config_invalid, exit 2 | none (component: settlement-worker) | fixed | b204282 (PR #97) |
| BUG-023 | 2026-12-07 18:16 | M6 | POSTGRES_HOST or WORKER_METRICS_HOST with an empty host label crashes the worker with exit 1 | none (component: settlement-worker) | fixed | 66eb19f (PR #98) |
| BUG-024 | 2026-12-07 21:00 | M6 | RedisOutageTest.flushed expects a cache miss while the gateway may still be bypassing Redis | none (component: ledger-api tests) | fixed | 24541db (PR #100) |
| BUG-025 | 2026-12-21 10:54 | M6 | test_reconciliation_lock.py's Redis-back spacing check counts a fail-open run | none (component: settlement-worker tests) | fixed | c59f294 (PR #105) |
| BUG-026 | 2026-12-21 11:07 | M6 | test_reconciliation_lock.py's dead-holder case assumes the kill lands before the lease it read expires | none (component: settlement-worker tests) | fixed | 8370917 (PR #106) |
| BUG-027 | 2026-12-21 12:01 | M6 | test_reconciliation_lock.py's dead-holder case fails when the hard kill takes longer than the holder's lease has left | none (component: settlement-worker tests) | fixed | 1e31def (PR #107) |
| BUG-028 | 2026-12-21 12:23 | M6 | test_reconciliation_lock.py's Redis-stopped case fails when a worker's first Postgres connect, made during the outage, exceeds its 1 s bound | none (component: settlement-worker tests) | fixed | b7d3201 (PR #108) |
| BUG-029 | 2026-12-21 17:12 | M6 | ConcurrentIdempotentTransferTest misses its server-overlap floor of 3 on CI (2) | P2 proof evidence, D-067, D-106 (component: ledger-api tests) | fixed | 5433db4 (PR #113) |
| BUG-030 | 2026-12-21 20:49 | M6 | slo:error_ratio:rate7d{slo="write_latency"} is negative (−0.444) after ledger-api restarts hide a counter reset | none (component: infra/prometheus rules, D-170) | fixed | c1f7d65 (PR #114) |
| BUG-031 | 2026-12-22 09:41 | M6 | The reconciler skips its own tick when its previous lease hasn't quite expired, so LedgerDrift can miss alerts.md's 75 s bound | D-171 detection bound for LedgerDrift (component: settlement-worker reconciliation lease, D-144) | fixed | 2bb750b (PR #117) |
| BUG-032 | 2026-12-22 14:59 | M6 | ConcurrentIdempotentTransferTest misses its re-derived server-overlap floor of 2 on CI (1) | P2 proof evidence, D-067, D-106 (component: ledger-api tests) | fixed | 4ef5dd8 (PR #118) |

---

## Entry template

Copy below the line for each new bug. IDs are sequential: `BUG-001`, `BUG-002`, …

---

### BUG-NNN — <short title>

- **Found:** YYYY-MM-DD HH:MM · M<n> · Task T<k> · branch `m<n>/t<k>-...`
- **Status:** open | fixed | won't fix (<why>)
- **Property / invariant touched:** P1–P4 · CLAUDE.md invariant #1–7 · none
- **Symptom:** What was observed. Exact error text, failing assertion, or wrong value (expected vs actual).
- **How detected:** Test name / CI run link / alert name / dashboard panel / manual check.
- **Reproduction:**
  ```powershell
  # minimal command(s) that reproduce it
  ```
- **Time to diagnose:** First observation → confirmed root cause, from the timestamps above and below.
- **Root cause:** The mechanism, not the symptom. Link the file and line(s).
- **Why it wasn't caught earlier:** Missing test, wrong assumption, gap in the spec, …
- **Fix:** What changed and why that removes the mechanism. Commit `<sha>` · PR #<n>.
- **Regression test:** Name and path. Red before the fix: <commit or CI link>. Green after: <commit or CI link>.
- **Decision Log impact:** New row D-xxx, or none.
- **Summary (one sentence):** Written only after Status = fixed.
- **Notes:**

---

### BUG-001 — Never-log-the-key test fails whenever an earlier test in its class fails

- **Found:** 2026-10-13 17:36 · M2 · Task T1 · branch `m2/t1-api-edge`
- **Status:** fixed
- **Component:** ledger-api tests
- **Property / invariant touched:** none (the D-049 "key is never logged" check could not be trusted)
- **Symptom:** `ApiEdgeWebTest.apiKeyIsNeverLogged` failed even though the application never logged the key. Surefire output:
  ```
  java.lang.AssertionError:
  [captured log output]
  Expecting actual:
    "
    .   ____          _            __ _ _
  ...
  not to contain:
    "test-only-key-alpha"
  	at dev.aryanyeole.ledgerapi.api.ApiEdgeWebTest.apiKeyIsNeverLogged(ApiEdgeWebTest.java:100)
  ```
  The key in the captured output came from MockMvc's request dump for other failing tests in the class, e.g. `Headers = [X-Api-Key:"test-only-key-alpha", X-Correlation-Id:"req-123.abc_X"]` for `/v1/probe/whoami`.
- **How detected:** A local mutation run during T1, used to check that the new tests can fail. Two uncommitted mutations were applied: `MoneyDeserializer` accepting JSON numbers, and `MDC.remove` dropped from `CorrelationIdFilter`. The run was `.\mvnw.cmd -q test -Dtest=MoneyCodecWebTest,ApiEdgeWebTest`. The expected MDC failures (`missingCorrelationIdIsGenerated`, `suppliedCorrelationIdIsEchoedAndInMdcDuringRequest`) appeared, and so did the unexpected `apiKeyIsNeverLogged` failure.
- **Reproduction:**
  ```powershell
  # 1. In ApiEdgeWebTest.apiKeyIsNeverLogged, assert on output.getAll() instead of output.getAll().substring(start).
  # 2. Make another ApiEdgeWebTest test fail, e.g. delete MDC.remove(MDC_KEY) in CorrelationIdFilter.
  cd services\ledger-api; .\mvnw.cmd test "-Dtest=ApiEdgeWebTest"
  # Order-dependent: a failing test has to run before apiKeyIsNeverLogged in the same class.
  ```
- **Time to diagnose:** Not measured. First observation 17:36 (failing run's log timestamps); fix committed 17:39:22 in `3e1b0fb`, so diagnosis and fix took at most about 3 minutes.
- **Root cause:** `OutputCaptureExtension` captures output for the whole test class, so `output.getAll()` inside `apiKeyIsNeverLogged` also held the output of tests that ran before it. `@WebMvcTest` auto-configures MockMvc to print request details, all headers included, for every failing MockMvc test. Any earlier failure therefore put the test key into the captured text. [ApiEdgeWebTest.java:97-105](../services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/api/ApiEdgeWebTest.java#L97-L105)
- **Why it wasn't caught earlier:** The test passed in a fully green class and when run alone. It only fails when another test in the same class fails first, and no run with a failing test had happened before the mutation check.
- **Fix:** The test records the captured length when it starts and asserts only on `output.getAll().substring(start)`, the output written during its own requests. Commit `3e1b0fb` (branch), squash-merged as `ccbff46` · PR #14.
- **Regression test:** `ApiEdgeWebTest.apiKeyIsNeverLogged` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/api/ApiEdgeWebTest.java`).
  - **Red before the fix:** the local mutation run above. The pre-fix test was never committed, so there is no commit or CI link.
  - **Green after the fix:** a local rerun with only the `MDC.remove` mutation, where the two MDC tests failed and `apiKeyIsNeverLogged` passed.
  - **Still catches a real leak:** a local key-leak mutation (key concatenated into the 401 detail, which Spring's DEBUG resolver log prints) made it fail.
  - **Final green:** `.\mvnw.cmd verify` 132/0 on `3e1b0fb`, and PR #14 CI.
- **Decision Log impact:** none.
- **Summary (one sentence):** The never-log-the-key test read the whole class's captured output, so MockMvc's header dump from any earlier failing test made it fail; it now checks only the output written during its own requests.
- **Notes:**
  - Logged 2026-10-13 17:51, after the fix, at the owner's request. At the time it was found it was treated as a test-harness slip and described only in the PR #14 body. That ran against Rule 1 (open the entry before the fix).
  - The Symptom text is copied from the surefire report as it was displayed during the T1 session. The report file itself was overwritten by later runs.

---

### BUG-002 — Shared EXTERNAL fixture adds order-dependent failures to UnbalancedTransactionRejectedTest's failing-first run

- **Found:** 2026-10-13 18:12 · M2 · Task T2 (PR #15 review fixes) · branch `m2/t2-accounts-balance`
- **Status:** fixed
- **Component:** ledger-api tests
- **Property / invariant touched:** none. The P1 failing-first evidence (D-038) for `UnbalancedTransactionRejectedTest` is muddied; the trigger itself is unaffected.
- **Symptom:** At `-Dspring.flyway.target=1` the class reports 12 failures, where M1 (PR #10) reported 10. The 10 expected `deferred trigger must reject at commit()` failures are all present. The two extra failures come from a test that should pass at v1:
  ```
  [ERROR] Tests run: 14, Failures: 12, Errors: 0, Skipped: 0
  [ERROR]   UnbalancedTransactionRejectedTest.decimalAmountsBalanceExactly:102->assertBalancesMatchEntries:358 [[ledger_api_app] account 1 balance -400.3000 vs entries -800.2798]
  [ERROR]   UnbalancedTransactionRejectedTest.decimalAmountsBalanceExactly:102->assertBalancesMatchEntries:358 [[settlement_worker] account 1 balance -400.6000 vs entries -800.5798]
  ```
  Account 1 is `system:external`, created by `SystemAccountFixture` because V4 is absent at v1.
- **How detected:** The D-038 failing-first run requested in the PR #15 review, after the M1 suites moved to the get-or-create `SystemAccountFixture`:
  - command: `.\mvnw.cmd test "-Dtest=UnbalancedTransactionRejectedTest" "-Dspring.flyway.target=1"`
  - Flyway line: `Successfully applied 1 migration to schema "public", now at version v1`
  - baseline: compared against the PR #10 failure list.
- **Reproduction:**
  ```powershell
  cd services\ledger-api; .\mvnw.cmd test "-Dtest=UnbalancedTransactionRejectedTest" "-Dspring.flyway.target=1"
  # Expect 10 failures (PR #10); observe 12, the extra two being decimalAmountsBalanceExactly for both roles.
  ```
- **Time to diagnose:** Not measured separately. First observation 18:12, root-cause mechanism identified 18:13 (before this entry), from the failure text and the test bodies.
- **Root cause:** All tests in the class now post against one shared `system:external` account.
  - At v1 there is no balance trigger, so the "must be rejected" cases commit their unbalanced EXTERNAL legs.
  - They are the ones the test expects to be rejected: `unbalancedPairIsRejectedAtCommitNotInsert`, `singleEntryIsRejected`, `lateUnbalancedAppendIsRejected`, `fourthDecimalImbalanceIsRejected`.
  - Those committed legs never go through the balance update, so EXTERNAL's `balance` and `SUM(entries.amount)` drift apart.
  - `decimalAmountsBalanceExactly` runs later and asserts `balance = SUM(entries)` on that shared account, so it fails for a reason unrelated to its own posting.
  - In M1 each test inserted its own EXTERNAL account, so one test's committed garbage could not reach another test's assertions.
  - [UnbalancedTransactionRejectedTest.java:102](../services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/UnbalancedTransactionRejectedTest.java#L102), [:358](../services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/UnbalancedTransactionRejectedTest.java#L358)
- **Why it wasn't caught earlier:** At v2 and above the trigger rejects those commits, so nothing pollutes EXTERNAL and the full suite is green. The defect only shows below v2, in failing-first mode. The first PR #15 version (seeded-EXTERNAL lookup) could not run below v4 at all, so no failing-first run had been done with a shared EXTERNAL.
- **Fix:** In `balancedPostingCommits`, `decimalAmountsBalanceExactly` and `lateUnbalancedAppendIsRejected`, the shared EXTERNAL account is checked by deltas, not totals.
  - EXTERNAL's balance and `SUM(entries.amount)` are read before the posting and again after the test's assertions. Each read is one statement on a fresh connection that asserts `current_user` (D-036).
  - Both values must have moved by exactly the EXTERNAL leg (`assertMovedBy`).
  - Fresh CUSTOMER accounts keep the absolute `balance = SUM(entries)` check.
  - Other tests' postings, including commits that leak through below v2, can no longer reach this test's assertions.
  - Commit `1b6f5a4` on `m2/fix-bug-002`, squash-merged as **`82b29b9`** · PR #16.
- **Regression test:** The regression check is a local failing-first run (D-038), **not a CI test**. In CI the schema is always at the latest version, where the defect cannot occur.
  - Command: `.\mvnw.cmd test "-Dtest=UnbalancedTransactionRejectedTest" "-Dspring.flyway.target=1"`
  - Red before the fix: the run under Symptom (12 failures, including the 2 extra `decimalAmountsBalanceExactly` failures, one per role). It ran on the PR #15 tree committed as `82e0e27`, squash-merged as `3ec3ae6`.
  - Green after the fix (2026-10-13 18:25, on `1b6f5a4`): `now at version v1`, `Tests run: 14, Failures: 10, Errors: 0`. These are exactly PR #10's 10 `deferred trigger must reject at commit()` failures, with no `decimalAmountsBalanceExactly` failure. "Green" here means the run matches its M1 baseline; the 10 guard failures are designed-in.
  - Also checked: `EntriesAppendOnlyTest` at `-Dspring.flyway.target=2` still shows PR #11's 8 failures, and full `.\mvnw.cmd verify` is 171/0 at v4.
- **Decision Log impact:** none.
- **Summary (one sentence):** With one shared EXTERNAL account, leftovers from earlier tests broke an absolute balance check during failing-first runs; the shared account is now checked by what each test moved, and the v1 run again shows exactly M1's 10 failures.
- **Notes:**
  - `EntriesAppendOnlyTest` at `-Dspring.flyway.target=2` with the same fixture matches PR #11 exactly (22 run, 8 failures, same list), so it is not affected.
  - The line links under Root cause point at `3ec3ae6`, the version where the defect was found. The fix moved those lines.

---

### BUG-003 — Concurrency harness produces too little overlap on GitHub runners

- **Found:** 2026-10-14 13:26 (CI run time, 20:26 UTC) · M2 · after Task T6 (PR #20, merged as `0a414e7`) · branch `main`, then PR #21's branch `m2/t7-idempotency-semantics-proof`
- **Status:** fixed
- **Component:** ledger-api tests (`ConcurrentRequestHarness`, `ConcurrentIdempotentTransferTest`, `negativecontrols/CheckThenInsertIdempotencyTest`)
- **Property / invariant touched:** P2's proof evidence (D-067). Production behaviour is not implicated: in every failing run the proof's own assertions on effects held (1 transaction, 1 body, 100 × 201).
- **Symptom:** **Found on CI after the local green**: locally the 20-round soaks passed (proof 20/20; control n = 5–34 across runs). PR #20's own CI run passed. On GitHub-hosted runners (image `ubuntu-24.04`, version 20261012.334.1) the harness then failed twice:
  - CI run **38631908435** (push to `main`, `0a414e7`, after #20). Only the proof failed; the control passed with n = 15.
    ```
    CONCURRENCY control round=1 sentBeforeFirstResponse=78 peakInFlight=94 transactions=15 distinctBodies=16 statuses={201=100}
    CONCURRENCY real round=1 sentBeforeFirstResponse=42 peakInFlight=52 transactions=1 distinctBodies=1 statuses={201=100}
    [ERROR]   ConcurrentIdempotentTransferTest.lambda$hundredIdenticalTransfersCreateOneTransaction$0:62->round:124 [round 1: requests sent before the first response (was 42)]
    [ERROR] Tests run: 287, Failures: 1, Errors: 0, Skipped: 0
    ```
  - CI run **38633176987** (PR #21). Both failed:
    ```
    CONCURRENCY control round=1 sentBeforeFirstResponse=53 peakInFlight=66 transactions=1 distinctBodies=2 statuses={201=100}
    CONCURRENCY real round=1 sentBeforeFirstResponse=48 peakInFlight=74 transactions=1 distinctBodies=1 statuses={201=100}
    [ERROR]   ConcurrentIdempotentTransferTest.lambda$hundredIdenticalTransfersCreateOneTransaction$0:62->round:124 [round 1: requests sent before the first response (was 48)]
    [ERROR]   CheckThenInsertIdempotencyTest.lambda$naiveIdempotencyLetsDuplicatesThrough$0:61->round:94 [round 1: harness produced no overlap (new TRANSFER transactions = 1)]
    [ERROR] Tests run: 297, Failures: 2, Errors: 0, Skipped: 0
    ```
- **How detected:** the GitHub Actions `ledger-api` job (`./mvnw -B verify`) on the push to `main` after PR #20 merged, and on PR #21's checks. Reported by the owner; the lines above were taken from `gh run view <id> --log`.
- **Reproduction:**
  ```powershell
  # Not yet reproduced locally; it is timing-dependent on GitHub-hosted runners.
  gh run view 38631908435 --log
  gh run view 38633176987 --log
  ```
- **Time to diagnose:**
- **Root cause:** The harness's overlap floor was set from local runs, and its overlap metric counted client calls, not server arrivals.
  - **The floor came from local runs.** On the 4-processor GitHub runners, which share the machine with Postgres in Docker, far fewer of the 100 requests reach the server together than on the 16-thread development machine. The client-side floor of 50 was never reachable reliably there: PR #20's own CI already showed a peak of exactly 50 and a control peak of 36.
  - **The metric measured the wrong thing.** It counted threads that had called `HttpClient.send`, not requests that reached the server. In run 38633176987 the control had n = 1 while the client counted 53 "sent". The JDK client completes non-blocking connects on a single `SelectorManager` thread (`PlainHttpConnection.connectAsync` → `ConnectEvent`), so a cold round's connects are serialized behind it.
  - **Measured over ten report-only CI attempts** (run 38637012761 attempts 1–5 on `2167fa2`, run 38639703432 attempts 1–5 on `8228670`, all with the warm-up), as server-side "arrived before the first completed":
    - proof 7, 8, 17, 23, 12, 19, 7, 13, 12, 20 (**min 7**);
    - control 13, 13, 19, 16, 14, 13, 13, 47, 15, 4, with control n = 8, 7, 8, 8, 8, 9, 8, 13, 9, **2**.

    Locally (i5-1240P, 20 rounds) the proof's value is 40–100. Even after the warm-up, the client opens only 53–100 connections on CI, because requests overlap too little to need more.
- **Why it wasn't caught earlier:** The floor and the soak were calibrated on the development machine only. PR #20's CI passed twice, once exactly at the floor, and nothing flagged the margin. The CI logs carried no CPU count.
- **Fix:** Test sources only, no production change. Commits `2167fa2` (phase 1) and `a00e2d3` (phase 2) on `m2/fix-bug-003`, squash-merged as **`aaf2e1a`** · PR #22.
  - A warm-up round before the measured rounds.
  - A test-only server filter that measures requests that arrived before the first completed.
  - The proof's floor moved to that server-side value, as a tripwire for a serialized harness: `max(2, ⌊0.6 × 7⌋) = 4`.
  - Client-side metrics are report-only.
  - The negative control's n > 1 stays the primary overlap evidence on CI (D-067).
  - Hardware (processors, heap) and Tomcat/Hikari settings are logged with every run.
- **Regression test:** `ConcurrentIdempotentTransferTest` and `negativecontrols/CheckThenInsertIdempotencyTest` on CI.
  - **Red before:** runs 38631908435 and 38633176987 (attempt 1).
  - **Green after:** main run **38649323261**, attempts 1–5, all green (298 tests each, 4 processors, runner image `ubuntu-24.04`). It runs on commit `1bcc06b` (PR #23's merge), which contains the fix from `aaf2e1a`. The owner referred to it by `116177686515`, which is that run's settlement-worker job id at attempt 5.

    | Attempt | Proof `serverArrivedBeforeFirstCompletion` (floor 4) | Control n (must be > 1) |
    |---|---|---|
    | 1 | 7 | 9 |
    | 2 | 13 | 8 |
    | 3 | 10 | 7 |
    | 4 | 10 | 6 |
    | 5 | 18 | 7 |
- **Decision Log impact:** D-067 replaced (PR #22 description).
- **Summary (one sentence):** The concurrency harness's overlap floor was calibrated on the development machine and measured client calls rather than server arrivals, so it failed on 4-processor CI runners. A warm-up round, a server-side arrival metric with a CI-calibrated tripwire of 4, and the negative control as the primary CI overlap evidence fixed it (5/5 green on main).
- **Notes:**
  - Logged 2026-10-14 13:43, when reported, before any fix.
  - **Timing-dependent, confirmed:** CI run 38633176987 was re-run on the same commit (`ac414a3`) and attempt 2 passed (20:51 UTC). It passed narrowly:
    ```
    CONCURRENCY control round=1 sentBeforeFirstResponse=100 peakInFlight=100 transactions=2 distinctBodies=3 statuses={201=100}
    CONCURRENCY real round=1 sentBeforeFirstResponse=50 peakInFlight=66 transactions=1 distinctBodies=1 statuses={201=100}
    ```
  - Phase 1's floor rule `max(10, ⌊0.6 × CI min⌋)` gives 10 for CI min 7, which is above two of the five calibration values, so no floor was committed (2026-10-14). The owner changed the rule to `max(2, ⌊0.6 × CI min⌋)` (floor 4) and made the control the primary CI overlap evidence.
  - **The control is close to its own limit on CI:** run 38639703432 attempt 5 had n = 2 (server overlap 4). That's just above n > 1.
  - **PR #20's own CI runs were also marginal:** 38630949271 had proof peak 50 (then the floor) and control peak 36, n = 7. 38631761721 had proof 85/97 and control 67/74, n = 6.
  - The CI logs carry no CPU count for the runner, so the hardware behind these numbers is unknown.

---

### BUG-004 — OutboxRedeliveryTest case 2 depends on an earlier test having opened the producer's leader connection

- **Found:** 2026-10-19 19:45 · M3 · Task T5 · branch `m3/t5-outbox-redelivery-test`
- **Status:** fixed
- **Component:** ledger-api tests (`OutboxRedeliveryTest.brokerOutageMarksNothingAndLosesNothing`)
- **Property / invariant touched:** P3's proof evidence (D-099, case 2). Production behaviour is not implicated: in the failing run the relay threw within its own ack-wait bound and marked nothing, as designed.
- **Symptom:** OutboxRedeliveryTest case 2 run alone failed the paused-tick bound; the whole class (5 tests) had been green at 19:44 with the same code.
  ```
  OUTBOX_REDELIVERY broker_pause duplicates=0 pausedTickMs=8120 recoveryFailures=1 pausedFailure=org.apache.kafka.common.KafkaException: outbox acks not received within PT8S
  [ERROR]   OutboxRedeliveryTest.brokerOutageMarksNothingAndLosesNothing:323 [paused tick duration]
  Expecting actual:
    8.12S
  to be less than:
    8S
  ```
  In the full-class run the same case had `pausedTickMs=3027` with the producer's own delivery-timeout failure (`outbox send failed: … KafkaProducerException: Failed to send`).
- **How detected:** running case 2 in isolation (`-Dtest=OutboxRedeliveryTest#brokerOutageMarksNothingAndLosesNothing`) after the class's first green run, to check that the warm-up made the case independent of test order.
- **Reproduction:**
  ```powershell
  # With the warm-up at the start of brokerOutageMarksNothingAndLosesNothing reverted to:
  #   this.kafkaTemplate.partitionsFor(this.paymentsProperties.topic());
  cd services\ledger-api
  .\mvnw.cmd test "-Dtest=OutboxRedeliveryTest#brokerOutageMarksNothingAndLosesNothing"
  ```
- **Time to diagnose:** about 1 minute: observed at 19:45 (the run's log ended 19:45:43), and the warm-up was changed for the first fixed run, which started 19:46:49. The root cause below was inferred from the failure message: the relay's own ack wait fired (`acks not received within PT8S`) instead of the producer's delivery timeout. The fixed runs confirmed it; it was not confirmed separately with producer debug logs.
- **Root cause:** the warm-up used `partitionsFor(topic)`, which loads metadata over the bootstrap connection but doesn't open the connection to the partition leader. During the Docker pause the producer was still setting that connection up, so `delivery.timeout.ms` (3 s) never expired the batch, and the relay's own ack wait (`delivery-timeout + 5 s` = 8 s, `OutboxRelay.awaitAcks`) fired instead. The tick then took 8.12 s, just over the test's `< delivery-timeout + 5 s` bound. With an earlier test in the class, a real publish had already opened the leader connection, which hid it.
- **Why it wasn't caught earlier:** the warm-up was assumed to open every connection the paused tick would use, and the case was first run only as part of the whole class.
- **Fix:** the warm-up publishes one real record and awaits its ack before pausing: one committed outbox row, and one tick asserted to return 1. That opens the leader connection, so the paused tick always fails on the producer's delivery timeout. The buggy warm-up was never committed; the fix is part of commit `a44d366` · PR #32, squash-merged to `main` as `e1aa6dc`.
- **Regression test:** `services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/OutboxRedeliveryTest.java`, case 2 (`brokerOutageMarksNothingAndLosesNothing`), run alone and in the full class.
  - **Red before:** the isolated run at 19:44:59–19:45:43, `pausedTickMs=8120`, with the `partitionsFor` warm-up (local, i5-1240P).
  - **Green after:** isolated runs at 19:46:49 and 19:47:27 (`pausedTickMs=3036`, `3038`); full class at 19:48:07 (`pausedTickMs=3033`); `.\mvnw.cmd clean verify` (`pausedTickMs=3031`, 514 tests green). Durations are the test's own `System.nanoTime()` measurement of the paused tick.
- **Decision Log impact:** D-099 names the warm-up (one published record, not `partitionsFor`) and rejects a metadata-only warm-up (PR #32 description).
- **Summary (one sentence):** Case 2's `partitionsFor` warm-up loaded metadata but left the partition-leader connection unopened, so run alone the paused tick waited out the relay's 8 s ack wait instead of the producer's 3 s delivery timeout; publishing one real record before the pause makes it pass on its own and in the class.
- **Notes:**
  - Logged 2026-10-19 20:41, **after the fix**, at the owner's request. Rule 1 (open the entry before the fix) was not followed: the warm-up was changed in place without stopping first, as CLAUDE.md requires. The Symptom and timestamps above are taken from the saved run logs, not reconstructed.

---

### BUG-005 — OppositeTransfersNoDeadlockTest misses the D-067 server-overlap floor on CI

- **Found:** 2026-10-19 23:25 · M3 · Task T9 · branch `m3/t9-crash-recovery-test`
- **Status:** fixed
- **Component:** ledger-api tests (`OppositeTransfersNoDeadlockTest.oppositeTransfersAndDepositsNeverDeadlock`)
- **Property / invariant touched:** P2's proof evidence (the D-067 tripwire against a serialized harness). Production behaviour is not implicated: in the failing round all 60 requests returned 201, there were exactly 50 new transfers and 10 new deposits, and A, B and EXTERNAL each had balance = entry sum.
- **Symptom:** ledger-api CI failed on PR #36 head `d01a3dc` (run 39380129034): OppositeTransfersNoDeadlockTest round 1, seed 285447679987, server overlap 3 < floor 4. 519 of 520 tests passed. The branch doesn't touch ledger-api; the same test passed on the branch's two previous CI runs (39376345797 on `a79f44e`, 39376621986 on `0ae5dcf`).
  ```
  DEADLOCK round=1 seed=285447679987 processors=4 serverArrivedBeforeFirstCompletion=3 arrivalSpreadMs=39 reusedConnections=60/60 clientSentBeforeFirst=23 peakInFlight=54 statuses={201=60} newTransfers=50 newDeposits=10 A=1005.0000/1005.0000 B=1005.0000/1005.0000
  [ERROR]   OppositeTransfersNoDeadlockTest.lambda$oppositeTransfersAndDepositsNeverDeadlock$0:82->round:147 [round 1 (seed 285447679987): requests that arrived at the server before the first completed (was 3)]
  Expecting actual:
    3
  to be greater than or equal to:
    4
  [ERROR] Tests run: 520, Failures: 1, Errors: 0, Skipped: 0
  ```
- **How detected:** CI on a docs/CI-only commit (`d01a3dc`, which only raised the settlement-worker job's `timeout-minutes` from 4 to 8): https://github.com/aryanyeole/Ledger_Service/actions/runs/39380129034. The time above is the failed job's completion (06:25:36 UTC); the log was read and this entry opened at 23:40.
- **Reproduction:**
  ```powershell
  # Not reproduced locally (the floor is a CI-runner calibration). The seed only fixes the request order, not the overlap:
  cd services\ledger-api
  .\mvnw.cmd test "-Dtest=OppositeTransfersNoDeadlockTest" "-Dledger.test.shuffle.seed=285447679987"
  ```
- **Time to diagnose:** under an hour. Found at 23:25; the per-test minima that confirm the root cause came from the first full CI-history analysis in T9b, run on 2026-10-20 between 00:03 (the collection's first test run, file time) and 00:18 (BUG-006's failure, which came after it).
- **Root cause:** (confirmed from the data in T9b; the hypothesis was only partly right.)
  - **A 10-observation minimum isn't a stable lower bound.** The D-067 floor of 4 = ⌊0.6 × 7⌋ came from the minimum of 10 CI observations of one test, ConcurrentIdempotentTransferTest. Its 65 observations now reach 6 (7 → 6), first on BUG-003's own follow-up run (38641481141 attempt 4).
  - **It was applied to three tests with no CI data of their own**, whose tails differ (minimums 3 to 11) even though three of four medians are within 12 ± 1.
  - **The observation that broke the shared floor** was OppositeTransfersNoDeadlockTest's minimum of 3.
  - Per-test CI distributions (retained history plus 10 fresh runs; the inclusion rule is in PR #37):

    | Test | n | min | median | max |
    |---|---|---|---|---|
    | ConcurrentIdempotentTransferTest | 65 | 6 | 13 | 45 |
    | OppositeTransfersNoDeadlockTest | 53 | 3 | 12 | 26 |
    | ConcurrentIdempotentPaymentTest | 35 | 11 | 20 | 52 |
    | PaymentAuthorizeLockOrderTest | 35 | 4 | 12 | 27 |
- **Why it wasn't caught earlier:** each test after ConcurrentIdempotentTransferTest adopted the harness's shared constant without any CI data of its own, and nothing asked for a test's floor to be re-derived as its observations grew. The miss needed a tail value below 4, and OppositeTransfersNoDeadlockTest's first came after 35 green observations.
- **Fix:** each tripwire test has its own floor, derived from its own CI history with D-067's formula (D-106): ConcurrentIdempotentTransferTest 3, OppositeTransfersNoDeadlockTest 2, ConcurrentIdempotentPaymentTest 6, PaymentAuthorizeLockOrderTest 2. Each constant's comment records n, the minimum and the runs. The harness keeps `UNCALIBRATED_SERVER_OVERLAP_FLOOR = 2` as the starting floor for a test without its own calibration. The correctness assertions are unchanged.
  - **Commits:** PR #37 (`746870f`, interim floors at 2 for the fresh runs, then the calibration commit), squash-merged to `main` as `c54fae3`.
- **Regression test:** the four tripwire tests: `ConcurrentIdempotentTransferTest`, `OppositeTransfersNoDeadlockTest`, `ConcurrentIdempotentPaymentTest`, `PaymentAuthorizeLockOrderTest` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/`).
  - **Red before:** CI run 39380129034 (`d01a3dc`): overlap 3 < floor 4.
  - **Green after:** 10 fresh CI attempts (PR #37: run 39383847328 attempts 1–6 on `d376884`, run 39493178184 attempts 1–4 on `746870f`; the harness and test files are byte-identical across the two). Every value is at or above the calibrated floors: fresh minimums 8, 5, 11 and 6. Attempt 6's one failure was BUG-006, not an overlap floor. Then the final head's CI run in PR #37.
- **Decision Log impact:** D-106 (per-test floors; amends D-067 and D-068), PR #37's description.
- **Summary (one sentence):** The shared overlap floor of 4 came from a 10-observation minimum of one test and was applied unchanged to three tests with no CI data of their own; OppositeTransfersNoDeadlockTest's tail reached 3. Each test now has its own floor from its own full CI history.
- **Notes:**
  - The observation counts were first given as 54 (ConcurrentIdempotentTransferTest, with 6 of the 10 fresh attempts). The 65 above also includes the last 4 fresh attempts and the CI runs from PR #38 and its merge.
  - ConcurrentIdempotentTransferTest's floor drops from 4 to 3. PaymentAuthorizeLockOrderTest's is 2, not 3: run 39390836141 (main, after PR #38 merged) reached 4.

---

### BUG-006 — KafkaTopicReader finds no partitions for a topic created moments earlier

- **Found:** 2026-10-20 00:18 · M3 · Task T9b · branch `m3/t9b-overlap-floor-calibration`
- **Status:** fixed
- **Component:** ledger-api tests (`KafkaTopicReader.readAll`, used by `OutboxRelayTest.relayStopsWhenItsTopicHasTheWrongPartitionCount`)
- **Property / invariant touched:** none observed. The test's assertions on the relay itself (two ticks returning 0, the main relay ignoring the topic, 3 rows with `published_at` null) all passed before the failing line; the failure is in the test's own read of the topic.
- **Symptom:** CI run 39383847328 attempt 6 on PR #37 head `d376884` (the interim T9b commit; test-only changes to the four overlap-floor tests and the harness constant) failed in ledger-api. 519 of 520 tests passed; attempts 1–5 of the same run, on the same commit, passed.
  ```
  [ERROR] dev.aryanyeole.ledgerapi.OutboxRelayTest.relayStopsWhenItsTopicHasTheWrongPartitionCount(CapturedOutput) -- Time elapsed: 0.359 s <<< FAILURE!
  java.lang.AssertionError:
  [partitions of m3t4-one-196d395a-e9ab-4e95-a956-e30f7a1f2786]
  Expecting actual not to be empty
  	at dev.aryanyeole.ledgerapi.KafkaTopicReader.readAll(KafkaTopicReader.java:49)
  	at dev.aryanyeole.ledgerapi.OutboxRelayTest.relayStopsWhenItsTopicHasTheWrongPartitionCount(OutboxRelayTest.java:222)
  [ERROR] Tests run: 520, Failures: 1, Errors: 0, Skipped: 0
  ```
- **How detected:** the 10-attempt CI calibration loop for T9b (build manual §9's loop, run twice), at attempt 6: https://github.com/aryanyeole/Ledger_Service/actions/runs/39383847328/attempts/6. The time above is the failed job's completion (07:18:39 UTC); the entry was opened at 00:21.
- **Reproduction:**
  ```powershell
  # Not reproduced locally; seen once in 6 CI attempts of the same commit.
  gh run view 39383847328 --attempt 6 --log
  ```
- **Time to diagnose:** same session. Observed at 00:18; the attempt's log was downloaded at 00:19 (file time); the guard's "not visible yet" lines that confirm the mechanism were found while preparing the fix plan, before the fix runs at 00:45. The exact time of that finding wasn't recorded.
- **Root cause:** `KafkaTopicReader.createTopic` returned as soon as `createTopics(...).all().get()` completed, but the new topic was not yet visible in the broker's metadata. The test then ran on a topic that metadata reads couldn't see. The failing attempt's log shows this for at least ~50 ms:
  - **07:18:11.459 and .480 UTC (the two ticks):** `RelayTopicGuard` logged `Outbox relay topic m3t4-one-196d395a-… not visible yet after creation; retrying next tick` on both. Its describe found nothing, its create hit `TopicExistsException` (swallowed), and its second describe still found nothing, so the guard stayed UNCHECKED. That is its designed handling of this lag (T4), so it isn't a production defect.
  - **07:18:11.508–.514:** `readAll`'s consumer called `partitionsFor`, which returns an empty list immediately for a topic the broker doesn't know (it doesn't wait for the timeout). The `isNotEmpty` assertion at `KafkaTopicReader.java:49` failed.
  - **How rare:** across every retained CI log this test ran in 23 attempts. The guard logged "not visible yet" only in this one; in the other 22 it saw the topic on its first check and logged the stop.
  - **Waiting only in `readAll` would not have fixed the test:** the guard would still have been UNCHECKED, so the stop's ERROR line would have been missing and the test would have failed on that assertion instead.
- **Why it wasn't caught earlier:** the lag is rare (1 in 23 CI attempts), and the test's first assertions (both ticks return 0) pass whether the guard stopped or is still UNCHECKED. Only the ERROR-line check at the end of the test told the two apart, and it ran after `readAll`.
- **Fix (test code only; no `src/main` change):**
  - `KafkaTopicReader.createTopic` polls `describeTopics` until the topic is visible with the requested partition count. Deadline 15 s, 50 ms pauses; at the deadline it fails with `topic <t> not visible with <n> partitions within 15 s of creation (last: …)`.
  - `readAll` polls `partitionsFor` until the list is non-empty, under the same deadline and pause; at the deadline it fails with `no partitions for <t> within 15 s`.
  - `OutboxRelayTest`'s wrong-partition case now asserts the stop's single ERROR line straight after the two ticks, before the ticks' return values and anything else that relies on the stop. `RelayTopicGuard`'s state isn't visible from the test package, and `ready()` can't tell UNCHECKED from STOPPED.
  - Commit `ebc0cd5` · PR #38, squash-merged to `main` as `0eef4b2`.
- **Regression test:** `services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/OutboxRelayTest.java`, `relayStopsWhenItsTopicHasTheWrongPartitionCount`.
  - **Red before:** CI run 39383847328 attempt 6 (the failure above).
  - **Red for the new assertion (local, i5-1240P, D-051):** with `RelayTopicGuard` mutated to return UNCHECKED on a partition mismatch, as if the topic never became visible, the new assertion fails first: `OutboxRelayTest.relayStopsWhenItsTopicHasTheWrongPartitionCount:222 [ERROR lines naming m3t4-one-ee28098e-…] Expected size: 1 but was: 0`. Restored with `git restore`.
  - **Green after (local):** `OutboxRelayTest` 4/4 and `OutboxRedeliveryTest` 5/5; `.\mvnw.cmd clean verify` 520 tests, 0 failures.
  - **Green after (CI):** build manual §9's five-attempt loop on `ebc0cd5`, run 39388756885, attempts 1–5. Every attempt was green on both jobs (ledger-api `Tests run: 520, Failures: 0` each time, `OutboxRelayTest` 4/4), and the guard logged the stop on its first check every time. The lag did not recur in these five, so they show no regression, not that the race is gone (see Notes).
- **Decision Log impact:** none. Test helpers that create a topic wait until it is visible in metadata before returning; no row unless the owner wants one.
- **Summary (one sentence):** A topic the test created could be briefly invisible in the broker's metadata, so the relay guard stayed UNCHECKED and the reader's `partitionsFor` returned no partitions. `createTopic` now waits until the topic is visible with its partitions, `readAll` waits for a non-empty partition list, and the test proves the stop from its ERROR line before relying on it.
- **Notes:**
  - **Correction to Property / invariant touched** (rule 3): the relay assertions that "passed before the failing line" (both ticks returning 0) passed with the guard UNCHECKED, not STOPPED. They were not evidence that the relay had stopped.
  - **What green runs can show:** the lag can't be induced on demand, so green runs show the fix causes no regression, not that the race is gone. The case for the fix is the mechanism: the test can no longer start the relay ticks before the topic is visible.

---

### BUG-007 — A dead letter whose envelope parsed but failed a later check carries no dlq.event_id

- **Found:** 2026-10-28 19:22 · M4 · Task T9 (planning) · branch `main` at `784bb7e`; fixed on `m4/t9a-dlq-event-id`
- **Status:** fixed
- **Component:** settlement-worker (`consumer._dead_letter`)
- **Property / invariant touched:** D-111 (the dead-letter record's headers and `message_dead_lettered`). CLAUDE.md invariants 1–7 are not affected: no DB write is involved, and the record, its key and value bytes, and the offset commit after the DLQ ack are all as specified.
- **Symptom:** a record whose envelope parses but which fails a later check is dead-lettered without `dlq.event_id`, and its `message_dead_lettered` has `event_id: null` and `correlation_id: null`. D-111 says `dlq.event_id` is present "if the envelope parsed". The case found: a valid `payment.authorized` envelope under a record key that isn't its `data.payment_id`. `consumer.classify` raises `InvalidEvent("record key ... does not equal data.payment_id ...")` after `envelope.parse` has succeeded. Expected: `dlq.event_id` = the envelope's `event_id`, and `message_dead_lettered` carrying that `event_id` and the envelope's `correlation_id`. Actual: the header is absent and both fields are null.
- **How detected:** manual check, reading `_dead_letter` against D-111 while planning T9's InvalidEvent case for a mis-keyed record, 2026-10-28. The time above is when the T9 plan reporting it was written (session transcript, 02:22 UTC on 2026-10-29). No test had exercised the mis-keyed case through `_dead_letter`, so no failing run preceded the finding; the regression test below is its first reproduction.
- **Reproduction:**
  ```powershell
  cd services\settlement-worker; .\.venv\Scripts\Activate.ps1
  pytest tests/unit/test_consumer_step.py -k "mis_keyed"
  ```
- **Time to diagnose:** none beyond the finding. The root cause was what the reading found at 19:22. The regression test's red run at 19:37 confirmed it.
- **Root cause:** `_dead_letter` ([consumer.py](../services/settlement-worker/src/settlement_worker/consumer.py), before the fix) took the event for `dlq.event_id` and the log's `event_id`/`correlation_id` from `consumer.classify(record)`, falling back to none on `InvalidEvent`. `classify` does two things: `envelope.parse(record.value)`, then, for `payment.authorized`, the check that the record key equals `data.payment_id`. A record that passed the first and failed the second therefore lost its envelope's identity in the dead letter.
  - **Affected:** a valid `payment.authorized` envelope whose record key is missing, not UTF-8, not a canonical UUID, or a different UUID.
  - **Not affected:** UnknownPayment, EventMismatch and an exhausted Unclassified record pass `classify`, so they always carried `dlq.event_id`. Records whose envelope doesn't parse correctly carry none.
- **Why it wasn't caught earlier:**
  - T7's dead-letter unit tests covered only two shapes: a value that isn't JSON, which never parses, and correctly keyed events (the exhausted Unclassified record).
  - `dead_letter.build`'s own tests pass `event_id` in directly, so they can't see how the caller derives it.
  - No test dead-lettered a record whose envelope parses but whose key check fails. T9's plan was the first to list that shape against D-111's "if the envelope parsed".
- **Fix:** `_dead_letter` now reads the event with `envelope.parse(record.value)` whenever the value is present and parses, independently of the checks after it (the record key, the payment row). If parsing fails, `dlq.event_id` stays absent and both log fields stay null. Nothing else changes: `classify`, the error class, `dlq.attempts`, the commit order, and `retry_scheduled`'s correlation id are as before. Commit `a03f730` · PR #52, squash-merged to `main` as `da44581`.
- **Regression test:** `services/settlement-worker/tests/unit/test_consumer_step.py::test_a_mis_keyed_record_is_dead_lettered_with_its_envelopes_event_id`. It sends a valid envelope under a different record key, with `correlation_id` `c-mis-keyed`, through `_step` with the T7 fakes. It expects one produce with `dlq.event_id` = the envelope's `event_id`, the commit after it, and `message_dead_lettered` with that `event_id` and `c-mis-keyed`.
  - **Red before:** commit `0357cce`, 2026-10-28 19:37:14:
    ```
    >       assert headers.get("dlq.event_id") == OTHER.encode()
    E       AssertionError: assert None == b'0f1e2d3c-4b5a-4987-8a6b-5c4d3e2f1a0b'
    FAILED tests/unit/test_consumer_step.py::test_a_mis_keyed_record_is_dead_lettered_with_its_envelopes_event_id
    1 failed, 15 deselected in 0.34s
    ```
  - **Green after:** commit `a03f730`, 19:37:50: `1 passed, 15 deselected`; unit tests `238 passed`.
  - **Full worker suite** (local, i5-1240P, jar rebuilt per D-083): `290 passed in 426.22s`, finished 19:45.
- **Decision Log impact:** none. The code now matches D-111.
- **Summary (one sentence):** `_dead_letter` took the event's identity from `classify`, which also checks the record key, so a mis-keyed record with a valid envelope was dead-lettered without `dlq.event_id` or a correlation id. It now reads them from `envelope.parse` whenever the envelope parses.
- **Notes:**

---

### BUG-008 — Retry-in-place scenario (b)–(d) reads the log before the committed offset, so a correct dead letter can fail its not-past check

- **Found:** 2026-11-02 11:53 · M4 · Task T10 (audit) · branch `main` at `7293e7a`; to be fixed on `m4/t10a-fix-bug-008`
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/failure_modes/test_retry_in_place.py`, `test_unclassified_retries_in_place_without_blocking_other_partitions`)
- **Property / invariant touched:** none in the worker. The check that can be fooled is the test's evidence for CLAUDE.md invariant 6 (the offset is committed only after the DLQ ack, D-111): it can fail when the worker behaved correctly.
- **Symptom:** no failing run of this test has been observed. What was found is a read order that can fail a correct worker:
  - **The loop** ([test_retry_in_place.py:159-170](../services/settlement-worker/tests/failure_modes/test_retry_in_place.py#L159-L170)) reads the log first: `message_dead_lettered` for P (line 159), then P's `retry_scheduled` lines (161).
  - **Then the offset:** for each retry it hasn't checked yet, it reads the group's committed offset (168) and asserts it is not past P.
  - **The possible false failure:** `AssertionError: after P's retry_scheduled attempt 4: committed offset <P+1> > P's offset <P>`.
  - **The same order failed for real** in an unmerged test. T10's case 5 (`test_processor_failures.py::test_transient_failures_do_not_count_toward_unclassified_exhaustion`, branch `m4/t10-processor-failures-proof` at `eaeae1b`) failed once in a full-suite run on 2026-11-02 (`1 failed, 302 passed in 682.84s`). It read the log first and the offset second:
    ```
    offset_committed = 4, offset = 3, when = "before P's dead letter"
    E       AssertionError: before P's dead letter: committed offset 4 > P's offset 3
    ```
    That race is fixed on the T10 branch (`7aeca2c`) and is not part of this entry (D-131 proposed). This entry covers the loop on `main` with the same order.
- **How detected:** a manual audit, which the owner asked for after the T10 case-5 failure. It covered every loop on `main` that asserts "the committed offset never passes P before its DLQ ack or event" and asked of each: does it read the log before the committed offset? Only this loop does.
  - **T7 (f)** (`test_retry_in_place.py:311`) also reads the log first. It is safe: the DLQ topic doesn't exist until line 313 creates it, so nothing can be committed in between.
  - **T9 case 4** (`test_dead_letter.py:236-241`) reads the committed offset first.
  - **The rest** (T7 (g), T9 cases 1–3 and 5, `support/failure_kit.py`) make no not-past assertion in a loop.
- **Reproduction:** deterministic, with a pause (local only, never committed). Insert `time.sleep(2.5)` in the loop iteration that first sees P's retry 4, right after the retries are read, then run:
  ```powershell
  cd services\settlement-worker; .\.venv\Scripts\Activate.ps1
  pytest tests/failure_modes/test_retry_in_place.py -k test_unclassified_retries_in_place_without_blocking_other_partitions
  ```
  On main's loop it fails at the committed-offset check (evidence (a) under Regression test).
- **Time to diagnose:** none beyond the finding. The audit at 11:53 found the offset read. The witness reads (below) were found while writing the fix plan, and evidence (a) and (b) confirmed both at 12:58 and 13:00.
- **Root cause:** the worker's order is fixed. In `_dead_letter` it awaits the DLQ ack ([consumer.py:391](../services/settlement-worker/src/settlement_worker/consumer.py#L391)), then writes and flushes `message_dead_lettered` (392; `LineWriter` flushes every line, [logging_setup.py:18-21](../services/settlement-worker/src/settlement_worker/logging_setup.py#L18-L21)), and only then commits offset+1 (409). After that, the records behind P on its partition (R) are processed and settle.
  - **Two reads came after the log.** The loop read the log first (the dead letter, then the retries), and only afterwards two pieces of the state its checks assert:
    - **the committed offset** (asserted not past P);
    - **the statuses of the payments behind P** (asserted still AUTHORIZED, scenario (d)).

    Either read could see the effects of a dead letter the log read had missed.
  - **The witness read was masked.** Before the fix it was taken before the offset read in the same iteration, so whenever R had settled, the offset check had already failed first. It shows up on its own once only the offset read is moved (evidence (b)).
  - **Why log-first fails:** the loop reads the log before the offset. If P's dead letter and its commit both happen between the two reads, the loop has seen "no dead letter yet" and then reads an offset past P.
  - **When it can happen:** only the check for retry 4 can hit this, because after retries 1–3 the next run is another retry and commits nothing. With (b)'s backoff (500, 1000, 2000, 2000 ms), P's 5th run starts 2000 ms after retry 4 is logged.
  - **How the window narrows:** the loop records checks when it *sees* a retry, not when the retry happened. The iteration that first sees retry 1 then calls `_publish_until` to publish Q, which authorizes, publishes and reads back positions, one candidate at a time. If that call takes long enough, retries 2–4 are first seen together in a later iteration, and part of retry 4's 2000 ms backoff has already gone by. Each check also opens several DB connections (dedup, postings, P's status, each witness's status) before its offset read. How long these steps take has not been measured.
  - **This is reasoning, not a measurement.** No run of (b)–(d) has failed this way.
- **Why it wasn't caught earlier:** T7 (b) was written before T9 case 4 established "committed offset first, then the evidence" for this kind of check. T9's audit of (b)–(d) (inventory row 4) looked at what the scenario asserts, not at the order of its reads. The window needs a stall of most of a 2000 ms backoff, and no run has hit it.
- **Fix (test code only):** each loop iteration now takes a snapshot of everything its checks assert before it reads the log: the committed offset, P's dedup row, postings and status, and every witness's status. Then it reads the log: the dead letter, then the retries.
  - **Why the snapshot is sound.** The worker flushes `message_dead_lettered` before it commits and before anything behind P settles. So when the log read shows no dead letter, the snapshot predates it.
  - **Retries seen with the dead letter** get P's own checks only (no dedup row, no posting, AUTHORIZED), which still hold after a dead letter. Their not-past and witness parts are skipped.
  - **Every retry still gets an entry:** `[c[0] for c in checks] == [1, 2, 3, 4]`.
  - **Floor:** at least `FULL_CHECKS_FLOOR` = 2 full checks are required (D-106's rule, n = 20, minimum 4; see below). `first_past` is unchanged.
  - **Commits:** `93698e0` (the reordered loop) and `e10e3a6` (the floor), on `m4/t10a-fix-bug-008` · PR #55, squash-merged to `main` as `3ed04ce`.
- **Regression test:** `services/settlement-worker/tests/failure_modes/test_retry_in_place.py::test_unclassified_retries_in_place_without_blocking_other_partitions`, with the reordered loop.
  - **The evidence.** Each variant was local only, staged first, then restored with `git restore`, and `git diff --quiet` gave exit 0. Each has the 2.5 s pause above; the backoff after retry 4 is 2000 ms, so run 5, the DLQ ack, the event, the commit and R's settle land inside it.
    - **(a) Red, main's order** (12:58:55):
      ```
      E       AssertionError: after P's retry_scheduled attempt 4: committed offset 2 > P's offset 0
      1 failed, 4 deselected in 49.01s
      ```
    - **(b) Red, only the offset read moved before the log** (13:00:03). The witness check fails, with R read after it settled:
      ```
      >       assert all(c[3:] == tuple("AUTHORIZED" for _ in c[3:]) for c in checks), checks
      E       AssertionError: [(0, 0, 'AUTHORIZED', 'AUTHORIZED'), (0, 0, 'AUTHORIZED', 'AUTHORIZED'), (0, 0, 'AUTHORIZED', 'AUTHORIZED'), (0, 0, 'AUTHORIZED', 'SETTLED')]
      1 failed, 4 deselected in 64.53s (0:01:04)
      ```
    - **(c) Green, the full fix** (13:07:05): `RETRY_FULL_CHECKS full=4 of 4`, `1 passed, 4 deselected in 46.07s`. A first attempt at 13:05:23 errored in stack setup (BUG-009) and was re-run.
  - **20 runs of the scenario alone, without the pause,** one stack per run:
    - **Results:** 20 passed and 0 failed. Every run had `RETRY_FULL_CHECKS full=4 of 4` (distribution: 4 → 20 runs; minimum 4).
    - **When:** runs 1–15 from 13:08 to 13:20:35, runs 16–20 from 15:25 to 15:29:43.
    - **The interruption:** one attempt errored in stack setup with BUG-009's symptom (13:35:51, 912.55 s). It reached no scenario code, so it wasn't counted as a scenario run and was replaced (run 16 of 20 is the replacement). It is recorded in BUG-009's entry.
- **Decision Log impact:** none.
- **Summary (one sentence):** Scenario (b)–(d) read the log before the committed offset and the statuses of the payments behind P, so a dead letter, its commit and R's settle landing between those reads could fail its checks on a correct worker. Each iteration now snapshots the asserted state before reading the log, and retries first seen with the dead letter get only the checks that still hold.
- **Notes:**
  - **A related consequence of the same "checks when seen" timing (reasoning, for the fix plan):** if retries 2–4 *and* the dead letter all land while `_publish_until` runs, the next iteration's log read finds the dead letter and leaves the loop with those retries unchecked. `assert len(checks) == 4` would then fail, also on a correct worker. The fix plan should say whether it covers this too.
  - **Resolved by the fix:** retries are now read after the dead letter in the same iteration, so all four always get an entry. Only their full checks depend on timing, and the floor covers those.

---

### BUG-009 — The worker stacks' Kafka startup wait reports a started broker as not started, long after its 90 s timeout

- **Found:** 2026-11-02 13:37 · M4 · Task T10a (BUG-008's evidence runs) · branch `m4/t10a-fix-bug-008` at `93698e0`, harness code as on `main` at `020c3f8`; entry on `m4/t10b-fix-bug-009-010`
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/support/stack.py`, `kafka()`)
- **Property / invariant touched:** none. A test errors at setup before the system under test runs.
- **Symptom:** a module's stack setup errors in `stack.kafka()`. Neither run reached its test.
  - **Run 1:** `pytest tests/failure_modes/test_retry_in_place.py -k test_unclassified_retries_in_place_without_blocking_other_partitions`, finished 13:35:51 →
    ```
    E               TimeoutError: Container did not emit logs containing 'Kafka Server started' within 90.000 seconds. Container status: running, health: no health check. Recent stdout: ...tenerType=CONTROLLER, nodeId=1] Enabling request processing. (kafka.network.SocketServer)
    E               [2026-11-02 20:21:01,000] INFO Awaiting socket connections on 0.0.0.0:9093. (kafka.network.DataPlaneAcceptor)
    4 deselected, 1 error in 912.55s (0:15:12)
    ```
  - **The container had started.** It was `dcc313e321a4`, created 20:20:51 UTC (13:20:51). Its own log (`docker logs -t`, read at 13:37) has the line the wait looks for 11 s after creation: `2026-11-02T20:21:02.025521120Z [2026-11-02 20:21:02,025] INFO [KafkaRaftServer nodeId=1] Kafka Server started`.
  - **The logs the wait saw were stale.** The "Recent stdout" in the error was fetched after the timeout, more than a minute after that line was written, yet it ends at 20:21:01,000.
  - **It ran far past its timeout:** the run took 912.55 s against a 90 s startup timeout.
  - **Run 2:** the same error once before, at 13:05:23, in BUG-008's evidence run (c), `4 deselected, 1 error in 314.31s (0:05:14)`. Its container `04c9d3b0ab63` was removed (13:06) before its logs were read, so for that run it isn't known whether the line had been written.
- **How detected:** the errors above, in local runs on the i5-1240P, Docker client/server 29.7.2, json-file log driver. Run 1 was BUG-008's 20× repeat loop (run 16, after 15 passes). Run 2 was BUG-008's evidence run (c), which was then re-run and passed.
  - **Handling at the time:** I took the first error for an environment hiccup. I removed the leaked container and re-ran without opening an entry. The second error, and the stale "Recent stdout" next to the container's own log, made it a harness defect.
- **Reproduction:** Docker's misbehaviour itself was not reproduced on demand: two occurrences in roughly 20 stack starts on 2026-11-02 afternoon (BUG-008's evidence runs and repeat loop), none in the many earlier runs of these stacks.
  ```powershell
  # the saved evidence for run 1, in the session scratchpad:
  # bug009-dcc313-logs.txt (docker logs -t), bug009-dcc313-inspect.json, bug008-repeat-16.txt (pytest output)
  ```
  **The harness's failure is reproduced deterministically** by making the logs API slow and stale in the test: `DockerContainer.get_logs` is patched to sleep 5 s per call and return text without the line. The regression test below does exactly this.
- **Time to diagnose:** the stall mechanism in the library was read at about 15:35, while writing the fix plan. The red run at 15:55:25 confirmed that a slow, stale logs API alone produces the symptom. Why Docker's logs API answered late with stale output on 2026-11-02 was not established.
- **Root cause:** the broker's readiness depended on Docker's logs API, through testcontainers 4.15.0's `LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(90)` ([stack.py:288](../services/settlement-worker/tests/support/stack.py#L288) before the fix).
  - **The deadline is checked only between polls.** `wait_until_ready` checks it at the top of each poll. Each poll then makes three Docker API calls (`container.logs(stdout)`, `container.logs(stderr)`, `reload()`), and docker-py 7.2.0 gives each request a 60 s timeout. So one poll can run about 180 s past the deadline, and a few slow polls give 912 s.
  - **The wait trusts whatever text comes back.** When that text is stale, a broker that is up fails the wait. On a timeout, `start()` makes one more `logs()` call for the error's note, and it re-raises without stopping the container (BUG-010).
  - **The broker was ready all along.** `_wait_for_broker` (an admin client's `describe_cluster` at the advertised address) ran only after the log wait. It never got the chance.
  - **Not established:** why Docker 29.7.2 (json-file driver) served stale logs slowly. The fix doesn't depend on it.
  - **The same exposure in `postgres()`:** `PostgresContainer`'s `ExecWaitStrategy` (`psql` inside the container) is also a Docker API call per poll, under the same 60 s per-request timeout, checked between polls. It hasn't failed, and this fix leaves it as it is.
- **Why it wasn't caught earlier:** it hadn't happened before on these stacks, as far as the retained outputs show. The log wait had always been followed by the real readiness check, so nothing showed that the log wait was the weak part.
- **Fix (test code only):** `kafka()` no longer uses a log-message wait. `_wait_for_broker` is its only readiness gate:
  - **Bounds:** one overall deadline (`BROKER_READY_TIMEOUT_SECONDS` = 90). Each attempt (admin start + `describe_cluster`) is bounded by `asyncio.timeout(min(5 s, the time left))`, and each attempt's client close by 1 s.
  - **On timeout:** `TimeoutError` names the last attempt's error. The message carries the container's last log lines, fetched on a daemon thread bounded by 10 s (`DIAGNOSTIC_LOGS_TIMEOUT_SECONDS`). If Docker doesn't answer in time, the message says "container logs not fetched" instead.
  - **Commits:** `7469457` · PR #56, squash-merged to `main` as `7562fc0`.
- **Regression test:** `services/settlement-worker/tests/integration/test_stack_startup.py`. Real containers throughout.
  - **`test_kafka_is_ready_while_the_logs_api_is_slow_and_stale`:** with `get_logs` slow and stale, `kafka()` yields a working broker (`describe_cluster` answers), never calls `get_logs`, and is ready within the 90 s deadline.
  - **`test_the_readiness_gate_gives_up_by_its_deadline_naming_the_last_error`:** against an address nothing listens on, with a 5 s deadline, the gate raises within 5 s plus at most one attempt's bound plus 1 s, naming the last error.
  - **`test_a_failed_wait_carries_the_container_logs`** and **`test_a_failed_wait_whose_logs_call_blocks_raises_without_the_logs`:** with the gate forced to fail, the logs fetch is bounded. With `get_logs` blocking for 30 s, the error comes 10.5 s after the failure, stop included, and says the logs weren't fetched.
  - **Red before the fix** (main's `stack.py` in the working tree, staged first, restored with `git restore`, `git diff --quiet` exit 0; finished 15:55:25):
    ```
    STACK_SLOW_LOGS elapsed_s=97.5 logs_calls=16
    >               raise TimeoutError(
    E               TimeoutError: Container did not emit logs containing 'Kafka Server started' within 90.000 seconds. Container status: running, health: no health check. Recent stdout: stale: nothing logged since the controller started
    FAILED tests/integration/test_stack_startup.py::test_kafka_is_ready_while_the_logs_api_is_slow_and_stale
    ```
  - **Green after** (`7469457`), all six tests:
    ```
    STACK_SLOW_LOGS elapsed_s=4.6 logs_calls=0
    BROKER_GATE_FAILURE elapsed_s=5.01 message=Kafka at 127.0.0.1:61634 not ready by the deadline; last error: KafkaConnectionError("Unable to bootstrap from [('127.0.0.1', 61634, <AddressFamily.AF_INET: 2>)]")
    BLOCKED_DIAGNOSTICS raised_after_s=10.5
    6 passed in 25.92s
    ```
- **Decision Log impact:** none.
- **Summary (one sentence):** The Kafka stack's log-message wait trusted Docker's logs API, whose calls can block past the wait's timeout and return stale text, so a started broker could be reported as not started after 15 minutes. The bounded `describe_cluster` gate is now the only readiness check, and the logs are fetched only for a failed wait's message, within 10 s.
- **Notes:**
  - **BUG-008's numbering:** BUG-008 is open on `m4/t10a-fix-bug-008`, not yet on `main`, which is why it isn't in this file on this branch.
  - **Update:** BUG-008 merged in #55 and now appears above this entry. The note above applied to the branch before that merge.
  - **Occurrences in BUG-008's 20-run repeat loop** (counted by the owner's rule: a setup error with this symptom is not a scenario result; it is recorded here, its leaked container's `docker logs -t` and `docker inspect` saved, the container removed, and the run replaced):
    - **13:35:51:** Run 1 above (912.55 s). It was attempt 16 of the first pass, which stopped there. Container `dcc313e321a4` was removed just before the 15:25 runs; its evidence had been saved at 13:37.
    - **15:25–15:29:** five more attempts, no occurrence. They gave scenario runs 16–20.
    - **Total in the loop:** 1 occurrence in 21 stack starts.

---

### BUG-010 — A Kafka container whose startup wait fails is never stopped

- **Found:** 2026-11-02 13:37 · M4 · Task T10a (BUG-008's evidence runs) · harness code as on `main` at `020c3f8`; entry on `m4/t10b-fix-bug-009-010`
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/support/stack.py`, `kafka()`)
- **Property / invariant touched:** none. Leaked containers keep running on the developer's Docker host.
- **Symptom:** after each BUG-009 error the Kafka container was still running.
  - **At 13:06:** `docker ps` showed `04c9d3b0ab63 apache/kafka:4.3.1 Up 5 minutes`, labelled `org.testcontainers=true` / `org.testcontainers.lang=python`, 5 minutes after the pytest run that started it had exited. I removed it with `docker rm -f`.
  - **At 13:37:** `docker ps` showed `dcc313e321a4 apache/kafka:4.3.1 Up 15 minutes`, using 293.5 MiB, after run 1's pytest had exited at 13:35:51.
  - **Not reaped:** neither container had been removed by testcontainers' Ryuk reaper when it was found.
- **How detected:** `docker ps -a` and `docker inspect` while investigating BUG-009.
- **Reproduction:** deterministic. Make the start fail right after the container is up by wrapping `DockerContainer.start` (which `PostgresContainer` reaches through `super().start()`) to raise once it returns. Then check `docker inspect -f {{.State.Running}}` on the container it created. The regression test below does exactly this.
- **Time to diagnose:** the leak's mechanism below was found at 13:37 by reading `kafka()`. Why Ryuk didn't reap the containers was established at 15:57 (see Notes).
- **Root cause (leak):** `kafka()` calls `container.start()`, which runs the startup wait, at [stack.py:289](../services/settlement-worker/tests/support/stack.py#L289), before its `try:`/`finally: container.stop()` (290-295). When the wait raises, the container is running but `stop()` is never called.
  - **`postgres()` has the same shape** (start at 154, `try` at 155). No Postgres start has failed so far, but it would leak the same way.
  - **testcontainers doesn't clean up either:** a failed `start()` re-raises without stopping the container it created.
- **Why it wasn't caught earlier:** no Kafka start had failed before BUG-009.
- **Fix (test code only):** `kafka()` and `postgres()` call `container.start()` inside the `try`, so `finally: container.stop()` runs whenever the start or the readiness wait fails. `stop()` is a no-op if the container was never created. Commit `7469457` · PR #56, squash-merged to `main` as `7562fc0`.
- **Regression test:** `services/settlement-worker/tests/integration/test_stack_startup.py::test_a_container_whose_start_fails_is_stopped`, parametrized `[kafka]` and `[postgres]`. It forces a failure right after the container is up and asserts the container isn't running afterwards. In the red run, its cleanup removed the containers left behind.
  - **Red before the fix** (main's `stack.py` in the working tree, staged first, restored with `git restore`, `git diff --quiet` exit 0; finished 15:55:25):
    ```
    E           AssertionError: apache/kafka:4.3.1 container 2ebca8037d7a left running
    E           AssertionError: postgres:17.11 container 6a746e6c4b6a left running
    FAILED tests/integration/test_stack_startup.py::test_a_container_whose_start_fails_is_stopped[kafka]
    FAILED tests/integration/test_stack_startup.py::test_a_container_whose_start_fails_is_stopped[postgres]
    3 failed in 114.64s (0:01:54)
    ```
    The third failure in that run is BUG-009's test.
  - **Green after** (`7469457`): both parameters pass in `6 passed in 25.92s` (with BUG-009's tests). No Testcontainers container was running afterwards.
- **Decision Log impact:** none.
- **Summary (one sentence):** `kafka()` and `postgres()` started their container before the `try` whose `finally` stops it, and testcontainers doesn't clean up a failed start, so a failed readiness wait left the container running. The start is now inside the `try`.
- **Notes:**
  - **Why Ryuk didn't reap the leaked containers** (established 15:56–15:57 with two probes, recorded here because the fix doesn't rely on Ryuk). testcontainers 4.15.0 starts a Ryuk container per session (`ryuk_disabled` is False here) and registers `atexit` → `Reaper.delete_instance`. That closes Ryuk's socket and then immediately stops and removes the Ryuk container (`auto_remove`). Ryuk prunes only after its reconnection timeout (`RYUK_RECONNECTION_TIMEOUT`, 10 s) once the socket closes, so on a normal interpreter exit it's gone before it prunes anything.
    - **Probe 1:** a process that started a container and was then killed abruptly (`Stop-Process -Force`, so no `atexit`). Its container and Ryuk were both gone between 5 and 15 s after the kill.
    - **Probe 2:** a process whose container's wait failed and which then exited normally, as pytest does after a setup error. No Ryuk container was present right after exit, and the container was still up 24 s later. I removed it.
    - **What this means:** a pytest run that fails at setup leaves its leaked container for good. That matches `04c9d3b0ab63` and `dcc313e321a4`.
  - **Four other leftover Testcontainers containers, found 2026-11-02** (the owner's listing, `leaked-containers-2026-10-28.txt`):
    - **Which:** `8e85b8c021c2` (apache/kafka:4.3.1), `84c69396be5d` (postgres:17.11), `f0ef080c2027` (apache/kafka:4.3.1) and `b7bfc2ed61a1` (postgres:17.11). All four carry `org.testcontainers=true`, `org.testcontainers.lang=python`, `org.testcontainers.version=4.15.0` and the same `org.testcontainers.session-id=a91c1e17-d4c0-4a23-9206-370cf421d83f`.
    - **When:** created 2026-10-28 22:54:34/37 and 2026-10-29 03:06:48/51. All were status Exited (255) on 2026-11-02. The listing's last column is 2026-11-02T18:23:46.55Z for all four, the same instant to the millisecond.
    - **Where from:** they date from the T10 full-suite run that was cut off when an earlier working session ended. They aren't failed starts, so this bug's mechanism doesn't explain them. A test session that never ran its fixtures' teardown, ended by a normal exit, would leave them unreaped for the same Ryuk reason. How that run's process actually ended isn't known.
    - **Not removed;** the owner decides.
    - **Update, 2026-11-02 ~16:25:** the owner asked for the four to be removed. By then `docker rm` reported `No such container` for each, and no container with `org.testcontainers=true` was left. They had been removed some other way since they were last listed. I don't know how.

---

### BUG-011 — Failure-mode setups that publish until a payment lands on a chosen partition give up after a fixed 12 or 15 tries, so a correct run fails about 0.7% of the time

- **Found:** 2026-11-02 16:12 · M4 · Task T10b (BUG-009/010's full-suite run) · branch `m4/t10b-fix-bug-009-010` at `50d2105`, test code as on `main` at `3ed04ce`; entry on `m4/t10c-fix-bug-011`
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/failure_modes/`: `test_retry_in_place.py::_publish_until`, `test_connection_loss.py::_publish_until`, `test_processor_failures.py::_one_per_partition`)
- **Property / invariant touched:** none. A scenario errors in its setup before the worker processes anything.
- **Symptom:** in the full worker suite on `m4/t10b-fix-bug-009-010` at `50d2105` (jar rebuilt; finished 16:09:29), scenario (b)–(d) failed in its setup:
  ```
  >       r, _ = _publish_until(fm, group, customer, merchant, lambda pos: pos[0] == p_partition and pos[1] > p_offset)
  >       raise AssertionError(f"no candidate matched within {limit} publishes: {others}")
  E       AssertionError: no candidate matched within 12 publishes: {UUID('ea84aefe-2b6e-4c2f-90c4-138f262748ad'): (2, 0), UUID('86dbe4e6-ae07-4e43-aa66-1ffce89b101d'): (2, 1), UUID('4d25641d-458e-4d49-ab0b-bbfc2d45cd84'): (0, 0), UUID('f419c204-d557-4443-8d91-c2b2d3e18750'): (0, 1), ...
  FAILED tests/failure_modes/test_retry_in_place.py::test_unclassified_retries_in_place_without_blocking_other_partitions
  1 failed, 308 passed, 1 warning in 592.61s (0:09:52)
  ```
  - **The positions:** the 12 candidates' (partition, offset) were (2, 0), (2, 1), (0, 0), (0, 1), (0, 2), (2, 2), (0, 3), (2, 3), (0, 4), (2, 4), (2, 5), (2, 6). That's six on each of partitions 0 and 2 and none on P's partition (1).
  - **The rest of the run was unaffected.** The run's one warning came from a different cause in that branch's own new code; it is fixed there and is not part of this entry.
- **How detected:** that full-suite run, local i5-1240P.
- **Reproduction:** not on demand with real payments, since the partition of a random payment id can't be chosen. The draw loop's limit is reproduced deterministically instead, with scripted partition sequences in place of the broker (`tests/unit/test_draw_until.py`, below).
- **Time to diagnose:** none beyond reading the failure. The helper's fixed limit and the candidates' partitions are both in the output.
- **Root cause:** each candidate is a new payment with a random UUID, published keyed by its id with the real partitioner. Its partition is effectively random over the topic's 3 partitions. The helpers give up after a fixed number of tries.
  - **The odds, assuming a uniform partitioner (reasoning, not measured):**
    - **`_publish_until` for a payment on P's partition** (p = 1/3 each try), used by `test_retry_in_place.py:155` ((b)–(d), R) and `test_connection_loss.py:180` (R): a miss in 12 tries has probability (2/3)^12 ≈ 0.77% per run of each.
    - **`_one_per_partition`** (`test_processor_failures.py:161`, T10 case 3): one payment on each of the 3 partitions within 15 tries. A miss has probability 3·(2/3)^15 − 3·(1/3)^15 ≈ 0.69% per run.
    - **Q in (b)–(d)** (`test_retry_in_place.py:187`): needs any other partition, so a miss in 12 has probability (1/3)^12 ≈ 2×10⁻⁶. Negligible.
  - **The limits:** 12 (since #46, `bd32c37`) and 15 (#54).
- **Why it wasn't caught earlier:** each run has a sub-1% chance to fail. Passing runs don't show the limit is too tight, and no earlier run hit it.
- **Fix (test code only; the real partitioner kept, D-103/D-105):** one shared helper in `tests/support/failure_kit.py` replaces all three call sites.
  - **`draw_until(draw, done, cap=PUBLISH_CAP)`:** draws until `done(drawn)` holds and returns `{key: (partition, offset)}` in draw order. After `cap` draws it fails with the partition tally and every position drawn.
  - **`PUBLISH_CAP = 64`,** with the odds in a comment (reasoning, uniform partitioner assumed):
    - one target partition (2/3)^64 ≈ 5×10⁻¹²;
    - all three partitions ≈ 3·(2/3)^64 ≈ 2×10⁻¹¹;
    - any other partition (1/3)^64.
  - **`publish_until(fm, customer, merchant, done, *, amount="10.00")`** draws real payments: authorize `amount` (a decimal string, D-047), publish from the outbox row, read the position back. `newest_position(drawn)` gives the latest draw's position.
  - **The call sites keep their own conditions and return shapes:**
    - R in (b)–(d), Q in (b)–(d) (the other candidates on P's partition still become witnesses), and R in `test_connection_loss.py` (d);
    - `_one_per_partition` in T10 case 3, now a thin wrapper.
  - **Commit:** `0252caf` · PR #57, squash-merged to `main` as `873c84e`.
- **Regression test:** `services/settlement-worker/tests/unit/test_draw_until.py`. No broker; scripted partition sequences:
  - **Draw 13:** a target partition first drawn on draw 13 is found.
  - **Draw 16:** all three partitions, first covered on draw 16, are found.
  - **Never met:** the loop fails after exactly 64 draws, with the message `no draw satisfied the condition within 64 draws; partition tally {0: 32, 2: 32}; drawn: {...}`.
  - **Red** (`PUBLISH_CAP` mutated; staged first, restored with `git restore`, `git diff --quiet` exit 0 after each):
    - **Cap 12 (the old limit):** `3 failed`. Draw 13 is never reached (`within 12 draws; partition tally {0: 6, 2: 6}`), and likewise the draw-16 case and the never-met case (`assert 12 == 64`).
    - **Cap 15 (`_one_per_partition`'s old limit):** `2 failed, 1 passed`. The draw-16 case fails (`within 15 draws; partition tally {0: 8, 2: 7}`) and the never-met case fails (`assert 15 == 64`); the draw-13 case passes.
  - **Green** (cap 64, `0252caf`): `3 passed`.
  - **The call sites themselves** run in the full suite. `test_retry_in_place.py` (b)–(d), `test_connection_loss.py` (d) and `test_processor_failures.py` case 3 all pass there.
- **Decision Log impact:** none.
- **Summary (one sentence):** Setups that needed a payment on a particular partition, or one on every partition, gave up after a fixed 12 or 15 random draws, so a correct run failed about 0.7% of the time. One shared helper now draws until the condition holds, up to 64 draws (a miss ≈ 10⁻¹¹), and reports the partition tally if it ever misses.
- **Notes:**
  - **Numbering:** BUG-009 and BUG-010 are on `m4/t10b-fix-bug-009-010`, not yet on `main`, which is why they aren't in this file on this branch.
  - **Update:** BUG-009 and BUG-010 merged in #56 and now appear above this entry. The note above applied to the branch before that merge.

---

### BUG-012 — ledger-api's startup hung after "Root WebApplicationContext: initialization completed", before Flyway's first database line, through a 120 s health wait

- **Found:** 2026-11-02 18:51 (entry opened; the failing run finished 18:22:03) · M4 · Task T11 (its third full-suite run) · branch `m4/t11-reconciliation` at `6e925de`, ledger-api and the stack builders as on `main` at `873c84e`; entry on `m4/t11a-fix-bug-012`
- **Status:** fixed
- **Component:** ledger-api startup (the jar in server mode), seen through the settlement-worker test stack (`tests/support/stack.py`, `ledger_api()`)
- **Property / invariant touched:** none observed. ledger-api never finished starting, so it served no request.
- **Symptom:** in the full worker suite on `6e925de` (jar rebuilt per D-083; `346 passed, 5 errors in 768.67s`), all five tests of `tests/failure_modes/test_processor_failures.py` errored in setup. That module's `fm` fixture builds the failure_modes stack, and the ledger-api jar never became healthy:
  ```
  >           with stack.ledger_api(database, jar, log_dir) as api:
  >       pytest.fail(f"ledger-api not healthy at {base_url}:\n{log_path.read_text(errors='replace')[-4000:]}")
  E       Failed: ledger-api not healthy at http://127.0.0.1:52564:
  ERROR tests/failure_modes/test_processor_failures.py::test_an_unavailable_processor_is_retried_then_called_once
  (and the module's four other tests, the same way)
  ```
  - **The stuck jar's log** (`failure-modes2/ledger-api.log` in that run's pytest temp dir, 16 lines, saved at 18:22:54). After Spring Boot's banner it ends here, with nothing more for the rest of the 120 s health wait:
    ```
    2026-11-02T18:14:07.628-07:00  INFO 25428 --- [ledger-api] [           main] d.a.ledgerapi.LedgerApiApplication       : Starting LedgerApiApplication v0.0.1-SNAPSHOT using Java 21.0.4 with PID 25428 (C:\Users\Aryan\Projects\Ledger_Service\services\ledger-api\target\ledger-api-0.0.1-SNAPSHOT.jar started by Aryan in C:\Users\Aryan\Projects\Ledger_Service\services\settlement-worker)
    2026-11-02T18:14:07.640-07:00  INFO 25428 --- [ledger-api] [           main] d.a.ledgerapi.LedgerApiApplication       : No active profile set, falling back to 1 default profile: "default"
    2026-11-02T18:14:14.720-07:00  INFO 25428 --- [ledger-api] [           main] o.s.boot.tomcat.TomcatWebServer          : Tomcat initialized with port 52564 (http)
    2026-11-02T18:14:14.778-07:00  INFO 25428 --- [ledger-api] [           main] o.apache.catalina.core.StandardService   : Starting service [Tomcat]
    2026-11-02T18:14:14.778-07:00  INFO 25428 --- [ledger-api] [           main] o.apache.catalina.core.StandardEngine    : Starting Servlet engine: [Apache Tomcat/11.0.24]
    2026-11-02T18:14:14.910-07:00  INFO 25428 --- [ledger-api] [           main] b.w.c.s.WebApplicationContextInitializer : Root WebApplicationContext: initialization completed in 6945 ms
    ```
  - **A healthy start in the same run** (the e2e stack's `ledger-api.log`) logs, right after that line: `org.flywaydb.core.FlywayExecutor : Database: jdbc:postgresql://127.0.0.1:58277/ledger (PostgreSQL 17.11)`, then Flyway's validation, Tomcat started, and `Started LedgerApiApplication in 10.851 seconds`. Its context initialization took 3588 ms, against 6945 ms in the stuck one.
  - **Where it stopped:** the stuck jar stopped between those two lines, so on or before its first Postgres connection. This was right after the stack's migrate-only run of the same jar had succeeded against the same database, a few seconds earlier.
  - **The machine:** about 2.8 GB of 15.7 GB physical memory was free when it was checked after the run (not at 18:14).
  - **Nothing left behind:** the harness bounded the wait and cleaned up. PID 25428 was gone afterwards, and no Testcontainers container was left.
- **How detected:** the full-suite run above, local i5-1240P, the first time in many runs of these stacks. The other four failure_modes stacks and the e2e, negative-control and integration stacks in the same run started normally.
- **Reproduction:** deterministic. Start a migrated Postgres container, then `docker pause` it: its published port still accepts TCP, but nothing answers. Then start the jar against it, in server or migrate-only mode.
  - **The one-off run on the code as on `main`** (2026-11-02, started 19:26:55, both modes at once): both were still running after 180 s, with no Flyway line. The server-mode log was the same 16 lines as the symptom, ending at `Root WebApplicationContext: initialization completed in 7220 ms`.
  - **The `jcmd` thread dump of each** showed `main` blocked in a socket read during pgjdbc's startup handshake:
    ```
    "main" #1 [25696] prio=5 os_prio=0 cpu=11296.88ms elapsed=180.54s ... runnable
       java.lang.Thread.State: RUNNABLE
    	at sun.nio.ch.Net.poll(java.base@21.0.4/Native Method)
    	...
    	at java.net.Socket$SocketInputStream.read(java.base@21.0.4/Socket.java:1099)
    	...
    	at org.postgresql.core.PGStream.receiveChar(PGStream.java:480)
    	at org.postgresql.core.v3.ConnectionFactoryImpl.doAuthentication(ConnectionFactoryImpl.java:804)
    	at org.postgresql.core.v3.ConnectionFactoryImpl.tryConnect(ConnectionFactoryImpl.java:309)
    	at org.postgresql.core.v3.ConnectionFactoryImpl.tryConnectWithoutSsl(ConnectionFactoryImpl.java:147)
    	...
    	at org.postgresql.Driver.makeConnection(Driver.java:437)
    	at org.postgresql.Driver.connect(Driver.java:305)
    	at org.springframework.jdbc.datasource.SimpleDriverDataSource.getConnectionFromDriver(SimpleDriverDataSource.java:143)
    	...
    	at org.flywaydb.core.internal.jdbc.JdbcUtils.openConnection(JdbcUtils.java:73)
    	...
    	at org.springframework.boot.flyway.autoconfigure.FlywayMigrationInitializer.afterPropertiesSet(FlywayMigrationInitializer.java:67)
    ```
    The migrate-only dump showed the same frames. The process in the symptom behaved the same way: the same last log line, and no Flyway line. Why Postgres stopped answering on 2026-11-02 at 18:14 is not known.
- **Time to diagnose:** the mechanism was read from the sources of the versions in use (Spring Boot 4.1.1, pgjdbc 42.7.13, HikariCP 7.0.2) while writing the fix plan, after T11's PR #58 merged on 2026-11-02. The 19:26 run's thread dumps confirmed it.
- **Root cause:** nothing bounded ledger-api's first Postgres connection, so a database that accepts TCP but doesn't answer hung startup indefinitely, with nothing logged.
  - **Flyway's DataSource is a plain driver DataSource, not a pool.** With `spring.flyway.user` set, Boot's `FlywayAutoConfiguration.getMigrationDataSource` builds `DataSourceBuilder.derivedFrom(dataSource).type(SimpleDriverDataSource.class)`. `derivedFrom` copies only url, driverClassName, username and password, so none of Hikari's settings reach it.
  - **pgjdbc 42.7.13's defaults:**
    - `connectTimeout` 10 s covers the TCP connect only.
    - `sslResponseTimeout` 5 s covers the reply to the SSL request (the default `sslmode=prefer`); on that timeout pgjdbc retries without SSL.
    - `loginTimeout` is `"0"`, so `Driver.connect` runs `makeConnection` directly, unbounded.
    - `socketTimeout` is `"0"`, so `sendStartupPacket` and `doAuthentication` read with no timeout.
  - **Hikari's login timeout never applies.** HikariCP sets a JVM-wide `DriverManager.setLoginTimeout`, but `Driver.timeout()` reads `LOGIN_TIMEOUT.getOrDefault(props)`, which returns `"0"` when unset, so `DriverManager.getLoginTimeout()` is never consulted.
  - **Migrate-only mode** (D-083) builds the same Flyway DataSource, so it hung the same way.
- **Why it wasn't caught earlier:** it needs a database that accepts TCP and then doesn't answer, which no earlier run had produced. The worker harness's 120 s health wait and the migrate step's 120 s timeout turned the hang into a test error without showing where it stopped.
- **Fix** (`650a6a1`; D-132):
  - **`loginTimeout=10`** in `services/ledger-api/src/main/resources/org/postgresql/driverconfig.properties`. pgjdbc reads these classpath defaults for every connection in the JVM: Flyway's `SimpleDriverDataSource` in server and migrate-only mode, and the Hikari pool. They survive `SPRING_DATASOURCE_URL` replacing the URL.
  - **`socketTimeout: 60`** on the pool only (`spring.datasource.hikari.data-source-properties`). It doesn't reach Flyway's connection (`derivedFrom` doesn't copy it), so a long migration is never cut off.
  - **On a timeout during a startup connection,** the context fails and the process exits 1 (D-083).
  - **What happens to the connect thread** (pgjdbc 42.7.13, `Driver.ConnectTask`): when `loginTimeout` fires, the attempt is abandoned. It is marked abandoned and its daemon connect thread is cancelled with an interrupt, best effort. A thread that keeps running closes any connection it later establishes, so nothing leaks. On the pool, that thread's blocked reads are bounded by the 60 s `socketTimeout`, which pgjdbc sets on the stream before the startup handshake.
  - **The harness** (`824e02b`): a `jcmd` thread dump is taken before a hung ledger-api is killed, whether the server mode's health wait or the migrate-only run timed out.
  - **Commits:** `824e02b` and `650a6a1` · PR #59, squash-merged to `main` as `5d7e331`.
- **Regression test:**
  - **`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/ConnectionTimeoutsTest.java`** (Testcontainers Postgres plus a local TCP server that accepts and never answers):
    - the pool's connection has network timeout 60 000 ms;
    - Flyway's DataSource is a `SimpleDriverDataSource` whose connection has network timeout 0;
    - both a `SimpleDriverDataSource` derived from Flyway's and a Hikari pool copied from the application's give up a login to the stalled server with "Connection attempt timed out", after 10.07 s and 11.03 s;
    - each login case has a 60 s JUnit timeout, so before the fix it fails instead of hanging.
  - **`services/settlement-worker/tests/integration/test_ledger_api_db_timeouts.py`:** the real jar against a paused Postgres, in server and migrate-only mode, exits 1 within 60 s with "Connection attempt timed out" in its log. On a miss it takes a thread dump before the kill.
  - **Red before the fix:** the one-off 180 s run and thread dumps above (code as on `main`).
  - **Green after** (`650a6a1`, jar rebuilt):
    - **The harness test:** server mode `exit=1 elapsed_s=22.1`, migrate-only `exit=1 elapsed_s=19.5`, `2 passed in 59.55s`.
    - **The same one-off script with the fixed jar** (both modes at once): exit 1 after 25.0 s and 21.0 s, each log with `Message : Connection attempt timed out.`
    - **The Java tests:** the four new ones pass, and `LockContentionTest` and `MigrateOnlyContextTest` pass unchanged.
- **Decision Log impact:** D-132.
- **Summary (one sentence):** ledger-api's first Postgres connection, Flyway's plain driver connection in server and migrate-only mode, had no login or read timeout, and Hikari's login timeout never reached pgjdbc, so a database that accepts TCP but doesn't answer hung startup forever in pgjdbc's `doAuthentication`. A 10 s `loginTimeout` for every pgjdbc connection now makes startup fail and exit 1, the pool's reads have a 60 s socket timeout, and the harness dumps the threads of any ledger-api it has to kill.
- **Notes:**
  - **What remains unknown:** why Postgres stopped answering in the 2026-11-02 18:14 run. The fix bounds the hang, and the new thread dump will locate the next one.

---

### BUG-013 — CheckThenInsertIdempotencyTest's round produced one transfer on CI, so the D-017 control failed its overlap check against a correct system

- **Found:** 2026-11-03 19:23 · M4 · Task T16a (calibration reruns) · branch `m4/t16a-closeout-calibration` at `f4904e2`, ledger-api code and tests as on `main` at `6775554` (that branch changes only `docs/bugs.md` and the settlement-worker job's `timeout-minutes`); entry on `m4/t16b-fix-bug-013`
- **Status:** fixed
- **Component:** ledger-api tests (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/negativecontrols/CheckThenInsertIdempotencyTest.java`, with the shared `ConcurrentRequestHarness`)
- **Property / invariant touched:** P2 proof evidence, D-067. On CI this control's n > 1 is the primary evidence that the harness overlaps requests; a round with n = 1 fails CI against a correct system. No system behaviour is wrong: the main code under test is not the naive controller.
- **Symptom:** the ledger-api job of CI run `41610244246`, attempt 10, failed in `./mvnw -B verify` (job finished 2026-11-03 19:18:16):
  ```
  [ERROR] dev.aryanyeole.ledgerapi.negativecontrols.CheckThenInsertIdempotencyTest.naiveIdempotencyLetsDuplicatesThrough()[1] -- Time elapsed: 0.148 s <<< FAILURE!
  [ERROR]   CheckThenInsertIdempotencyTest.lambda$naiveIdempotencyLetsDuplicatesThrough$0:68->round:126 [round 1: harness produced no overlap (new TRANSFER transactions = 1)]
  [ERROR] Tests run: 573, Failures: 1, Errors: 0, Skipped: 0
  ```
  The control's report lines from the same job (CI runs 1 round):
  ```
  CONCURRENCY control config processors=4 maxHeapMB=3996 hikari.maximumPoolSize=10 tomcat.maxThreads=200 tomcat.minSpareThreads=10 tomcat.keepAliveTimeout=60000 tomcat.maxKeepAliveRequests=100 rounds=1
  CONCURRENCY control warmup serverArrivedBeforeFirstCompletion=44 arrivalSpreadMs=111 connections=74 clientSentBeforeFirst=53 peakInFlight=76
  CONCURRENCY control round=1 processors=4 serverArrivedBeforeFirstCompletion=8 arrivalSpreadMs=80 reusedConnections=74/74 clientSentBeforeFirst=36 peakInFlight=48 transactions=1 distinctBodies=2 statuses={201=100}
  ```
  Observed, not yet explained: 8 requests reached the server before the first completed, yet only one TRANSFER was posted, and the 100 responses had 2 distinct bodies.
- **How detected:** CI, during T16a's 10-attempt §9 rerun loop on PR #63 (run `41610244246`, https://github.com/aryanyeole/Ledger_Service/actions/runs/41610244246/job/126343839352). Attempts 1–9 of the same run passed; the guarded loop stopped at attempt 10. The settlement-worker job of attempt 10 passed.
- **Reproduction:** deterministic, with the regression test's hooks (below): the owner holds after its claim, and a second request is sent while it is still in flight. On the code as on `main` the pair gives `serverArrivedBeforeFirstCompletion=2 transactions=1`, BUG-013's signature, every run. The CI failure itself is timing-dependent (see the history under Notes).
- **Time to diagnose:** observed 2026-11-03 19:18 (the job finished), entry opened 19:23. The mechanism was confirmed by a local run of the control with temporary per-request timings (20 rounds, reverted afterwards), whose output file was written at 19:50. The per-attempt CI history was written at 20:10.
- **Root cause:** the control's n > 1 depended on a race window that the harness's overlap metric doesn't measure.
  - **Where the race is.** `NaiveTransferController` checks the key in tx 1 (`SELECT … FROM idempotency_keys`), posts in tx 2, and claims the key in tx 3. A request becomes a duplicate only if its tx 1 runs before the first owner's tx 3 commits.
  - **Where the metric measures.** `ServerArrivals` records arrival in the outermost filter (`HIGHEST_PRECEDENCE`). That's before the rest of the filter chain, DispatcherServlet, JSON parsing and the Hikari connection for tx 1 (pool size 10). It records completion after the response is written.
  - **So the metric is a weaker condition.** "Arrived before the first completion" also counts requests that reached the filter while the owner was in tx 2, tx 3 or writing its response. Such a request reaches its check after the claim and replays.
  - **What the local run showed** (20 rounds, i5-1240P): the number of owners equalled the number of checks made before the first claim in every round, and the first completion came 0.4–2 ms after the first claim.
  - **In attempt 10,** only 8 requests arrived before the first completion, over an 80 ms spread. All 7 besides the owner reached their check after its claim. CI logs carry no per-request timings, so how long each took isn't measured.
  - **`distinctBodies=2` is D-044's owner-vs-replay formatting, not overlap.** The naive owner returns Jackson's bytes, while every replay returns the stored row's `response_body::text`, which Postgres normalizes. So `distinctBodies = n + 1` whenever any request replays: in 20 of 20 local rounds and 147 of 147 retained CI rounds. That's why the control's old `distinctBodies > 1` assertion passed even at n = 1. From the local run:
    ```
    owner : {"transaction_id":30,"kind":"TRANSFER","from_account_id":6,"to_account_id":7,"amount":"10.00","created_at":"2026-11-04T02:49:57.918094Z"}
    replay: {"kind": "TRANSFER", "amount": "10.00", "created_at": "2026-11-04T02:49:57.918094Z", "to_account_id": 7, "transaction_id": 30, "from_account_id": 6}
    ```
- **Why it wasn't caught earlier:** the same failure already happened on 2026-10-14 (run `38643951581`, attempt 4, see Notes), and that run was re-run to green without an entry. With one CI round per run, about 2 rounds in 127 since BUG-003's fix had n = 1, which is rare enough to pass as a one-off.
- **Fix (test code only; D-133):** in `NaiveTransferController`, the first request to find its key absent waits at a per-client, per-key `CountDownLatch(2)` until a second request has also found the key absent (10 s timeout).
  - **Nothing is held while it waits:** tx 1 has committed and tx 2 hasn't begun, so there's no transaction or connection.
  - **Concurrent requests:** two requests in the handler at once always both post, so n ≥ 2.
  - **A serialized harness:** it never sends a second request while the first waits, so the first goes on alone after 10 s, n = 1, and the overlap assertion fails as before.
  - **The bodies assertion is now exact:** `distinctBodies == n + (replays > 0 ? 1 : 0)`, with a D-044 comment.
  - **Commits:** `f35d42c` (the barrier) and `d1a787e` (the regression hook signals at the barrier only when the owner really waits) on `m4/t16b-fix-bug-013` · PR #64, squash-merged to `main` as `c1aaf55`.
- **Regression test:** `services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/negativecontrols/CheckThenInsertIdempotencyTest.java::twoRequestsInTheHandlerAtOnceAlwaysDuplicate`, with test-only hooks in `NaiveTransferController`.
  - **The hooks:** `arm(key)` makes the key's first owner hold after its claim until released. Its `blocked` signal fires when the owner really waits, at the barrier or in that hold.
  - **The test:**
    1. Send A. Wait for `blocked`.
    2. Send B and wait for its response.
    3. Release A.
    4. Assert both 201, `arrivedBeforeFirstCompletion` = 2 and n = 2.
  - **Red before the fix** (`0be3e4b`, hooks and test only):
    ```
    CONCURRENCY control regression serverArrivedBeforeFirstCompletion=2 transactions=1
    [ERROR]   CheckThenInsertIdempotencyTest.twoRequestsInTheHandlerAtOnceAlwaysDuplicate:98 [two requests in the handler at once: new TRANSFER transactions]
    expected: 2
     but was: 1
    ```
  - **Green after** (`d1a787e`): `CONCURRENCY control regression serverArrivedBeforeFirstCompletion=2 transactions=2`, `Tests run: 1, Failures: 0`.
  - **The barrier is what makes it deterministic** (D-051, stage-first): with the latch count at 1, the test is red again with `serverArrivedBeforeFirstCompletion=2 transactions=1`.
- **Decision Log impact:** D-133 (amends D-067).
- **Summary (one sentence):** CheckThenInsertIdempotencyTest's n > 1 needed a request's check to land inside the first owner's check→claim window, which arrival at the outermost filter doesn't guarantee, so on CI a round could post one transfer against a correct system (seen twice in 127 rounds since BUG-003's fix). A per-key barrier now holds the first owner until a second request has also found the key absent (D-133), so two requests in the handler at once always duplicate, and a deterministic regression test reproduces the old signature.
- **Notes:**
  - **The control's CI history before D-133.** All 147 retained rounds, one per run attempt, from 2026-10-14 to 2026-11-04, are in [`docs/evidence/bug-013-control-history.txt`](evidence/bug-013-control-history.txt). New TRANSFER transactions per round:

    | n | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 13 | 15 |
    |---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
    | rounds | 3 | 2 | 3 | 4 | 21 | 30 | 37 | 22 | 9 | 9 | 4 | 1 | 1 | 1 |

    min 1, p5 3, median 7, max 15. `arrivalSpreadMs` was 51 / 125 / 196 ms (min / median / max), and `serverArrivedBeforeFirstCompletion` was 4 / 17 / 55. Since #22 (BUG-003's fix) merged on 2026-10-14 there are 127 rounds: n = 1 twice, n = 2 never, n = 3 twice.
  - **The low tail, n ≤ 3:**

    | Run | Attempt | Run created (UTC) | Context | `arrived` | Spread (ms) | n |
    |---|---|---|---|---|---|---|
    | 38633176987 | 1 | 2026-10-14 20:34 | PR #21, before BUG-003's fix (old metric) | — | — | 1 |
    | 38633176987 | 2 | 2026-10-14 20:34 | PR #21, before BUG-003's fix (old metric) | — | — | 2 |
    | 38639703432 | 5 | 2026-10-14 21:22 | `m2/fix-bug-003` | 4 | 128 | 2 |
    | 38641481141 | 1 | 2026-10-14 21:35 | `m2/fix-bug-003` | 6 | 123 | 3 |
    | 38643951581 | 4 | 2026-10-14 21:55 | `main`, #21's merge push (`8526079`, after #22) | 7 | 114 | 1 |
    | 39505977882 | 1 | 2026-10-20 22:09 | `main` | 6 | 162 | 3 |
    | 41509010770 | 1 | 2026-11-02 19:20 | PR #54 | 6 | 100 | 3 |
    | 41610244246 | 10 | 2026-11-03 09:20 | PR #63 (this entry) | 8 | 80 | 1 |

  - **An earlier occurrence, not logged at the time.** Run `38643951581` is `main` at `8526079`, #21's merge push. It came two minutes after #22 (`aaf2e1a`), so it already had BUG-003's warm-up. Its attempt 4 failed in the ledger-api job, finishing 2026-10-14 15:16, with the same error:
    ```
    [ERROR]   CheckThenInsertIdempotencyTest.lambda$naiveIdempotencyLetsDuplicatesThrough$0:68->round:126 [round 1: harness produced no overlap (new TRANSFER transactions = 1)]
    [ERROR] Tests run: 297, Failures: 1, Errors: 0, Skipped: 0
    ```
    Attempts 1–3 and 5 of that run passed. It is the same defect, recorded here rather than as a separate entry.
  - **A collection error, corrected.** The first pass over the history used `gh run view --job <id> --log`. That reads the run's latest attempt's log archive, so every attempt of a re-run run showed its last attempt's line: for example, attempts 1–9 of `41610244246` all showed attempt 10's n = 1. Per-attempt logs need `gh run view <run> --attempt <n> --log`. The tables above and the evidence file come from that second pass.
  - **After the fix, locally** (on `f35d42c`; `d1a787e` changes only the armed key's signal, and the control's rounds arm no key): 200 rounds plus the regression test, `Tests run: 201, Failures: 0` (i5-1240P, 16 logical CPUs, Windows 11). n per round: min 2, median 11, max 26. One round had n = 2: `round=31 … serverArrivedBeforeFirstCompletion=89 arrivalSpreadMs=151 … transactions=2 distinctBodies=3`.

---

### BUG-014 — ConcurrentIdempotentPaymentTest misses its D-106 server-overlap floor on CI

- **Found:** 2026-11-16 15:33 · M5 · Task T3 · branch `m5/t3-idempotency-immutable`
- **Status:** fixed
- **Component:** ledger-api tests (`ConcurrentIdempotentPaymentTest.hundredIdenticalAuthorizesCreateOnePayment`)
- **Property / invariant touched:** P2's proof evidence (the D-067/D-106 tripwire against a serialized harness). Production behaviour is not implicated: in the failing round all 100 authorizes returned 201, there was exactly 1 payment and 1 authorize posting, and every response body was identical.
- **Symptom:** ledger-api CI failed on PR #68 head `8d7e4b0` (run 43970789309, attempt 1, job 133662081245): ConcurrentIdempotentPaymentTest round 1, server overlap 2 < floor 6. 626 of 627 tests passed; the settlement-worker job passed. The same CI run's warm-up round reached 11. The failure is in the overlap tripwire only; every correctness assertion of the round held.
  ```
  CONCURRENCY payments warmup serverArrivedBeforeFirstCompletion=11 connections=32
  CONCURRENCY payments round=1 processors=4 serverArrivedBeforeFirstCompletion=2 arrivalSpreadMs=77 clientSentBeforeFirst=47 payments=1 authorizes=1 distinctBodies=1 statuses={201=100}
  [ERROR] dev.aryanyeole.ledgerapi.ConcurrentIdempotentPaymentTest.hundredIdenticalAuthorizesCreateOnePayment()[1] -- Time elapsed: 0.145 s <<< FAILURE!
  java.lang.AssertionError:
  [round 1: requests that arrived at the server before the first completed (was 2)]
  Expecting actual:
    2
  to be greater than or equal to:
    6
  	at dev.aryanyeole.ledgerapi.ConcurrentIdempotentPaymentTest.round(ConcurrentIdempotentPaymentTest.java:139)
  [ERROR] Tests run: 627, Failures: 1, Errors: 0, Skipped: 0
  ```
- **How detected:** CI on PR #68 (T3, V16 `idempotency_keys_immutable`): https://github.com/aryanyeole/Ledger_Service/actions/runs/43970789309/job/133662081245. Runner: GitHub-hosted `ubuntu-24.04`, image version 20261111.370.1 (runner 20261103.629), `processors=4` from the test's config line; the ledger-api job doesn't log the CPU model (open issue). The time above is the failed job's completion (22:33:21 UTC); the log was read and this entry opened at 2026-11-17 00:24.
  - It was first treated as T3's own defect (D-131). It isn't: the failing line is the floor in a test already on `main`, and D-106 says a floor miss is logged. T3's change (one trigger call on the owner's key store) costs microseconds against a 77 ms arrival spread; recent CI runs of this test without V16 reached 13–41, including 26 on the same image (run 43957357015) and 13 and 20 on image 20261111.127.1 (runs 43960810566, 43983586424).
- **Reproduction:**
  ```powershell
  # Not reproduced locally (the floor is a CI-runner calibration). On 8d7e4b0, i5-1240P (16 logical CPUs), 20 rounds: overlap 66-100, all green.
  cd services\ledger-api
  .\mvnw.cmd test "-Dtest=ConcurrentIdempotentPaymentTest" "-Dledger.test.concurrency.rounds=20"
  ```
- **Time to diagnose:** see the times under How detected; the local reproduction and the comparison against other CI runs were done before this entry was opened.
- **Root cause:** a floor taken from a 35-observation minimum (11) isn't a lower bound on a shared 4-CPU runner. The miss is a timing tail, not a harness or code defect: the correctness assertions all held, and 47 requests had been sent by the client before the first completed (clientSentBeforeFirst=47), but only 2 reached the server's arrival filter before it did: on a shared 4-CPU runner the owner's request finished before the rest were scheduled onto server threads.
- **Why it wasn't caught earlier:** D-106 derives each floor from that test's CI minimum, which can only rise as a calibration until a run goes lower. This test's 35 calibration observations and every later run stayed at or above 11; the first value below 6 is this one.
- **Fix:** re-derive the floor per D-106 from the test's full retained CI history plus this observation: max(2, ⌊0.6 × min⌋). The other three tripwire tests' floors are unchanged (D-106 re-derives only the test that missed).
  - **History:** 125 observations, every retained run attempt from run 39212739781 (2026-10-19, the test's first CI run) to 2026-11-17, 94 runs, read per attempt (`gh run view <run> --attempt <n> --log`, BUG-013). min 2 (this run), then 6 (run 41762981604 attempt 1, main `72e2829`, 2026-11-04, which met the old floor exactly), 7, 7, 8; median 18; max 67. The 80 earlier run attempts predate the test; every attempt since has an observation. Per-attempt list: `docs/evidence/bug-014-payment-overlap-history.txt`.
  - **Floor:** max(2, ⌊0.6 × 2⌋) = 2, recorded with n, the minimum and the runs beside the constant.
  - **Commits:** `b418996` (floor and history) and `51c1020` (root-cause wording) on `m5/bug-014-payment-overlap-floor` · PR #70, squash-merged to `main` as `d71035f`.
- **Regression test:** `ConcurrentIdempotentPaymentTest` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/`).
  - **Red before:** CI run 43970789309 attempt 1 (`8d7e4b0`): overlap 2 < floor 6.
  - **Green after:** PR #70's CI (run 43988919154 on `b418996`: overlap 17; run 43989321669 on `51c1020`: 10) and `main` run 43990876717 on `d71035f`: overlap 25, all ≥ the floor of 2. No synthetic test.
- **Decision Log impact:** none (D-106 covers re-deriving a floor after a miss). Measured numbers' floors row changes at closeout.
- **Summary (one sentence):** ConcurrentIdempotentPaymentTest's server overlap reached 2 on a shared 4-CPU runner against a floor of 6 taken from a 35-observation minimum of 11; the floor is re-derived from the full history per D-106.
- **Notes:**
  - `main` run 43989828650 (`7753dda`, PR #68's squash, still on the old floor of 6) read 17 for this test; that run failed on BUG-015, not here.
  - BUG-015 (overlap readers could run before every arrival record existed) can only undercount overlap; whether it touched this run's 2 is unverified. Its fix makes every reader wait for the full count and print `requests=<n>`, which settles any future low reading.

---

### BUG-015 — CheckThenInsertIdempotencyTest's BUG-013 regression test counted one server arrival, not two, on main

- **Found:** 2026-11-16 17:44 · M5 · after PR #68 (T3) merged · branch `main`
- **Status:** fixed
- **Component:** ledger-api tests (`negativecontrols/CheckThenInsertIdempotencyTest.twoRequestsInTheHandlerAtOnceAlwaysDuplicate`; the arrival recorder `ServerArrivals` it reads)
- **Property / invariant touched:** P2's proof evidence (D-133's deterministic regression test for BUG-013). Production behaviour is not implicated: both requests returned 201 and the naive controller produced 2 TRANSFER transactions, which is the duplicate the control exists to show. Only the server-arrival count was wrong.
- **Symptom:** ledger-api CI failed on `main` at `7753dda` (PR #68's squash; run 43989828650, CI #156, attempt 1, job 133727272163). 626 of 627 tests passed; the settlement-worker job passed. The same test passed on every earlier retained CI run since PR #64 added it. In the same class, `naiveIdempotencyLetsDuplicatesThrough` passed (round 1: overlap 12, 7 transactions).
  ```
  CONCURRENCY control regression serverArrivedBeforeFirstCompletion=1 transactions=2
  CONCURRENCY control round=1 processors=4 serverArrivedBeforeFirstCompletion=12 arrivalSpreadMs=113 reusedConnections=78/78 clientSentBeforeFirst=41 peakInFlight=45 transactions=7 distinctBodies=8 statuses={201=100}
  [ERROR] Tests run: 2, Failures: 1, Errors: 0, Skipped: 0, Time elapsed: 1.700 s <<< FAILURE! -- in dev.aryanyeole.ledgerapi.negativecontrols.CheckThenInsertIdempotencyTest
  [ERROR] dev.aryanyeole.ledgerapi.negativecontrols.CheckThenInsertIdempotencyTest.twoRequestsInTheHandlerAtOnceAlwaysDuplicate -- Time elapsed: 0.079 s <<< FAILURE!
  org.opentest4j.AssertionFailedError:
  [both arrived before the first completed]
  expected: 2
   but was: 1
  	at dev.aryanyeole.ledgerapi.negativecontrols.CheckThenInsertIdempotencyTest.twoRequestsInTheHandlerAtOnceAlwaysDuplicate(CheckThenInsertIdempotencyTest.java:99)
  [ERROR] Tests run: 627, Failures: 1, Errors: 0, Skipped: 0
  ```
- **How detected:** CI on the push to `main` after PR #68 merged: https://github.com/aryanyeole/Ledger_Service/actions/runs/43989828650/job/133727272163. Runner: GitHub-hosted `ubuntu-24.04`, image version 20261111.127.1 (runner 20261103.629), `processors=4` from the control's config line. The time above is the failed job's completion (00:44:48 UTC); the log was read and this entry opened at 2026-11-17 01:00. The next push to `main` (`d71035f`, PR #70, run 43990876717) passed. `7753dda` changes no test or harness code that this test uses (V16 and DbRolePrivilegesTest / IdempotencyKeyCompletenessTest only), and the naive controller doesn't go through IdempotencyService.
- **Reproduction:** deterministic, with a local mutation (never committed): `Thread.sleep(200)` in `ServerArrivals`' filter `finally`, before `record()`.
  ```powershell
  cd services\ledger-api
  .\mvnw.cmd test "-Dtest=CheckThenInsertIdempotencyTest#twoRequestsInTheHandlerAtOnceAlwaysDuplicate"
  ```
  ```
  CONCURRENCY control regression serverArrivedBeforeFirstCompletion=0 transactions=2
  [both arrived before the first completed]
  expected: 2
   but was: 0
  ```
  The prediction was 1 (only A's record late); with a 200 ms delay B's record was late too, so neither existed when the test read them. Same mechanism, a wider window.
- **Time to diagnose:** the entry was opened at 01:00 with the mechanism as a hypothesis; the reproduction above confirmed it the same night.
- **Root cause:** `ServerArrivals`' filter writes each request's record in its `finally`, after `chain.doFilter` returns, by which time the response can already have reached the client. The test read `arrivals.overlap(key, …)` as soon as A's response arrived; A's `finally` hadn't run yet, so only B's record existed and "arrived before the first completion" counted 1. Every overlap reader in the harness had the same race; the 100-request rounds just made a missing record rarer to matter.
- **Why it wasn't caught earlier:** the `finally` almost always wins the race against the client's next statement: 26 of 27 retained CI attempts of this test recorded both arrivals. Nothing checked that a reader saw a record for every request it sent, and the summary lines didn't print the record count.
- **Fix:** in the readers, not the record point (completion is stamped after the response is written, so an earlier record would only trade missing entries for half-done ones). `overlap(keys, expectedRequests, seenPorts)` waits, bounded at 5 s (Awaitility, already on the test classpath through spring-boot-starter-test), until exactly `expectedRequests` records carry those keys; too few fails with "arrival records missing: got X of Y", too many fails too (a request recorded twice is a harness bug). Every caller passes the count it sent: ConcurrentIdempotentTransferTest, OppositeTransfersNoDeadlockTest, ConcurrentIdempotentPaymentTest, PaymentAuthorizeLockOrderTest and CheckThenInsertIdempotencyTest (rounds, warm-ups and the regression test). Every overlap summary line prints `requests=<n>`.
  - **Commits:** `6944070` (the readers) on `m5/bug-015-arrival-recorded-late` · PR #71, squash-merged to `main` as `5038914`.
- **Regression test:** `CheckThenInsertIdempotencyTest.twoRequestsInTheHandlerAtOnceAlwaysDuplicate` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/negativecontrols/`).
  - **Red before:** CI run 43989828650 (`7753dda`): 1 of 2; locally with the 200 ms mutation: 0 of 2 (above).
  - **Green after:** with the mutation still in place and the fix applied: `CONCURRENCY control regression serverArrivedBeforeFirstCompletion=2 requests=2 transactions=2`, passing (the reader waited). Mutation removed: the five overlap classes at default rounds all pass with `requests=` equal to the number sent (100, 100, 2, 60, 75). CI: PR #71's run 44001636141 on `6944070` and `main` run 44003553552 on `5038914` both printed `serverArrivedBeforeFirstCompletion=2 requests=2 transactions=2`.
- **Decision Log impact:** none (D-067's instrument, fixed). Published overlap figures can only have been undercounted by a missing record, so no Measured-numbers change; the calibrated floors stay conservative (D-106).
- **Summary (one sentence):** the arrival recorder writes each record after the response can reach the client, so a reader that ran right after its last response could miss a record; readers now wait for exactly the number of requests they sent and print it.
- **Notes:**
  - **Every retained CI attempt of this test** (read per attempt, `gh run view <run> --attempt <n> --log`; 27 attempts, from PR #64's run 41768685461 attempts 1-10 on `cc5408c` to `d71035f`): 26 printed `serverArrivedBeforeFirstCompletion=2 transactions=2`; only run 43989828650 attempt 1 (`7753dda`) printed `=1 transactions=2`. Run 43987278998 on `359b28e`, PR #68's head after main was merged in, has the same tree as the squash `7753dda` and printed `=2 transactions=2`, so the same code passed once and failed once.
  - **Link to BUG-014:** unverified. A missing record can only lower an overlap count, so it could have contributed to BUG-014's 2; the new `requests=<n>` print and the expected-count wait settle any future low reading.

---

### BUG-016 — RedisClientSmokeTest's context fails to start: the test Redis's empty check times out connecting

- **Found:** 2026-11-16 19:05 · M5 · while verifying BUG-015's fix · branch `m5/bug-015-arrival-recorded-late` (the failing code is on `main`, from PR #67)
- **Status:** fixed
- **Component:** ledger-api tests (`RedisTestcontainersConfiguration.EmptyRedis`, the D-138 `DBSIZE = 0` check run at context start; seen through `cache/RedisClientSmokeTest`)
- **Property / invariant touched:** none. No production code is involved: the failing call is the test configuration's own readiness check, before any test ran. D-138's "every test Redis starts empty" guard couldn't run, so the context refused to start.
- **Symptom:** a local full `.\mvnw.cmd -B verify` (working tree = `main` `d71035f` plus BUG-015's uncommitted test-only changes to `ServerArrivals` and its five callers) failed: `Tests run: 627, Failures: 0, Errors: 7`. All 7 errors are RedisClientSmokeTest's tests: its context failed once and the other six were skipped by the context failure threshold. The Redis container had started (Testcontainers' log wait for "Ready to accept connections" passed) about half a second before the check ran.
  ```
  19:05:26.020  tc.redis:7.4.11 : Creating container for image: redis:7.4.11
  19:05:26.667  tc.redis:7.4.11 : Container redis:7.4.11 started in PT0.6469841S
  Caused by: org.springframework.beans.BeanInstantiationException: Failed to instantiate [dev.aryanyeole.ledgerapi.RedisTestcontainersConfiguration$EmptyRedis]: Factory method 'emptyRedis' threw exception with message: Unable to connect to localhost/<unresolved>:64531
  Caused by: io.lettuce.core.RedisConnectionException: Unable to connect to localhost/<unresolved>:64531
  	at io.lettuce.core.RedisClient.connect(RedisClient.java:205)
  	at dev.aryanyeole.ledgerapi.RedisTestcontainersConfiguration$EmptyRedis.<init>(RedisTestcontainersConfiguration.java:60)
  Caused by: io.lettuce.core.RedisCommandTimeoutException: Connection initialization timed out after 100 millisecond(s)
  	at io.lettuce.core.protocol.RedisHandshakeHandler.lambda$channelRegistered$0(RedisHandshakeHandler.java:52)
  java.lang.IllegalStateException: ApplicationContext failure threshold (1) exceeded: skipping repeated attempt to load context for [... testClass = dev.aryanyeole.ledgerapi.cache.RedisClientSmokeTest ...]
  [ERROR] Tests run: 627, Failures: 0, Errors: 7, Skipped: 0
  ```
- **How detected:** the full local verify for BUG-015 (i5-1240P, 16 logical CPUs, Windows 11, Docker Desktop), run in the background; log read and this entry opened at 2026-11-17 02:10. RedisClientSmokeTest passed in every earlier run: the local verifies for T2, T3 and the BUG-014 branch, and every CI run since PR #67.
- **Reproduction:** deterministic, without load: `EmptyRedisProbeTest` starts the context's container (`RedisTestcontainersConfiguration.redisContainer()`), pauses it through Testcontainers' Docker client, schedules the unpause after 500 ms and constructs `EmptyRedis`. A paused container still completes the TCP handshake but doesn't answer HELLO, which is the reported failure. On `main`'s `EmptyRedis`:
  ```
  [ERROR] dev.aryanyeole.ledgerapi.EmptyRedisProbeTest.emptyCheckWaitsOutASlowFirstConnection -- Time elapsed: 9.287 s <<< ERROR!
  io.lettuce.core.RedisConnectionException: Unable to connect to localhost/<unresolved>:53897
  Caused by: io.lettuce.core.RedisCommandTimeoutException: Connection initialization timed out after 100 millisecond(s)
  ```
- **Time to diagnose:** opened 02:10 with a hypothesis; the deterministic reproduction above confirmed the failing step the next session.
- **Root cause:** `EmptyRedis` built its client with `RedisGateway.redisUri(...)`, so its first handshake to a just-started container ran under the production 100 ms initialization budget (D-137), and under a full verify's load that handshake took longer. The reproduction shows the class (any first handshake slower than 100 ms fails the context); the original trigger, machine load or Docker Desktop's port forwarding on Windows, is unverified. `RedisClientSmokeTest` had two more exposures of the same kind: `raw()` used the same URI against fresh containers, and the gateway-based tests called the gateway with no warm-up, so one slow first connect (which also opens the 1 s bypass) could fail several tests at once.
- **Why it wasn't caught earlier:** the first handshake to a local container normally completes well inside 100 ms; every earlier local verify and every CI run since PR #67 passed. Borrowing the gateway's production timeout for a harness readiness probe looked like reuse, not a bound.
- **Fix:** test sources only.
  - `EmptyRedis` builds its own URI (`RedisTestcontainersConfiguration.patientUri`: database 0, 5 s timeout, which also bounds the handshake) and retries connect + DBSIZE every 200 ms until a 30 s deadline, failing with the last exception. The `DBSIZE = 0` check (D-138) is unchanged.
  - `RedisClientSmokeTest.raw()` uses the same patient URI with the gateway's `clientOptions()`. A one-off probe showed the handshake is bounded by the URI timeout, not `TimeoutOptions`: patient URI (5 s) + `clientOptions()` (`TimeoutOptions` 100 ms) waited out a 500 ms pause and connected (`PING PONG; DBSIZE 0`), so the RESP3 assertion still exercises the gateway's real client options. Recorded in docs/design/cache-invalidation.md §2.3.
  - `RedisTestSupport.awaitGatewayReady(gateway)` polls a gateway read until it's available, bounded at 10 s (riding out bypass windows), failing with "gateway never connected"; `RedisClientSmokeTest` calls it in a `@BeforeEach`. T4's cache-on tests reuse it.
  - **Commit:** `3c3ea3a` · PR #72.
- **Regression test:** `EmptyRedisProbeTest.emptyCheckWaitsOutASlowFirstConnection` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/`).
  - **Red before:** the full local verify above (`RedisClientSmokeTest` context, 7 errors), and the reproduction on `main`'s `EmptyRedis` (above).
  - **Green after:** `EMPTY_REDIS_PROBE paused 500 ms, check passed after 548 ms`; `RedisClientSmokeTest` 7 of 7. The gateway warm-up has no red of its own beyond this one.
- **Decision Log impact:** none. D-137's 100 ms budget stays a production choice; the harness no longer borrows it.
- **Summary (one sentence):** the test Redis's empty check borrowed the gateway's 100 ms production timeout for its first handshake and failed the context when that handshake was slow; harness connections now use a patient 5 s URI with retries, and gateway-based tests warm the gateway first.
- **Notes:**
  - **Diagnosis:** "Connection initialization timed out" means TCP had connected; Lettuce starts that timer only once the channel is active. A `localhost` → `::1` failure would show as connection refused, not this, and the reproduction gives the same signature on the connected path, so the probe keeps `getHost()` and doesn't switch to 127.0.0.1.

---

### BUG-017 — The cache benchmark's mode-A validity rule invalidated a run for 13 API invalidation failures made during k6 setup

- **Found:** 2026-11-22 22:15 · M5 · T15, first benchmark set · harness on `main` since PR #85 (run at `948b156`); entry opened 2026-12-04 19:11 on branch `m5/bug-017-bench-validity`
- **Status:** fixed
- **Component:** cache benchmark runner (`scripts/bench-cache.ps1`, the "judge validity" step)
- **Property / invariant touched:** none. No production code is involved. The D-146 run-validity evidence is: the rule discarded a run for the phenomenon the benchmark measures, which biases the set that survives.
- **Symptom:** run A-1 of T15's first set was marked invalid for 13 failed API invalidations with Redis up. Console line:
  ```
  [bench] mode A run 1: valid=False passed=True judged reads did not complete; API invalidations failed with Redis up (13.0)
  ```
  - `docs/load-tests/raw/m5/A-1/counters.json` delta: API invalidations sent 3331, failed 13; worker invalidations sent 1920, failed 0.
  - **Timing (`api.log`, America/Phoenix):**
    - 22:12:34.087: `WARN … RedisGateway : Redis CONNECT failed (RedisConnectionException); reads, populates and the lease bypass Redis for 1000 ms`. This was the API's first Redis connection, made lazily by the first request.
    - 22:12:34.209 to 22:12:35.039: thirteen `WARN … BalanceCacheInvalidator : Balance cache invalidation failed; affected balances may be stale for up to the value TTL`.
    - 22:12:35: k6's `BENCH setup seed=42 vus=8 …` line.
    - 22:12:38.439: one `Redis EVAL failed (RedisCommandTimeoutException)`. No API warning after that.
  - So every failure happened during setup's deposits, and the runner's "before" snapshot (taken before k6 starts) counted them as the run's.
  - A-1's other reason, "judged reads did not complete", is the connection stall in Notes, not this defect.
- **How detected:** T15's first set, run by the user on 2026-11-22 22:12–22:55 with `.\scripts\bench-cache.ps1 -Modes A,B,C-stopped,C-paused -Runs 3 -DurationSeconds 180 -Vus 8 -OutageStartSeconds 60 -OutageSeconds 30`. A-1's `validity.json` was written at 22:15:37; the console line is above. Diagnosed from the raw outputs in `docs/load-tests/raw/m5/` before this entry was opened.
- **Reproduction:** apply the runner's validity rule to A-1's recorded `counters.json` (copied to `scripts/tests/fixtures/bug-017-A-1-counters.json`): `powershell -NoProfile -File scripts\tests\bench-validity.test.ps1`.
- **Time to diagnose:** the root cause was confirmed from the raw outputs before this entry was opened.
- **Root cause:** the mode-A branch of the validity step (`scripts/bench-cache.ps1` lines 426–430 on `main`) made any API or worker invalidation failure with Redis up invalidate the run.
  - It was written to catch misconfiguration: T14 smoke 4, where every worker invalidation failed because `localhost` resolved to `::1`.
  - But it also fires on partial failures, which are the phenomenon (D-135's load sensitivity).
  - And it fires on failures made during k6 setup: the "before" snapshot is taken before k6 starts, and the API opens its Redis connection lazily on first use.
  - So its verdict depended on whether one first connection happened to be slow, not on whether the mode ran as configured.
- **Why it wasn't caught earlier:** the T14 smoke runs (30 s, 2 VUs) had no partial failures with Redis up, so the rule was only ever exercised on the all-fail case it was written for.
- **Fix:** harness only (`scripts/`, `infra/k6/`). Commit `ec2d53f` · PR #87.
  - **The rule** moves to `scripts/bench-validity.ps1` (`Get-InvalidationVerdict`, dot-sourced by the runner).
    - In A, and in C outside the outage, a run is invalid only if a service sent no invalidations: it attempted none, or every attempt failed.
    - Partial failures are reported per run in `validity.json` (`invalidations`: sent, failed, `failed_ratio`).
    - B is unchanged.
  - **Gateway warm-up:** before the first counter snapshot, the runner reads PLATFORM_FEES's balance until `X-Cache` is `hit` or `miss`, bounded at 20 s. This removes the mechanism behind A-1's 13: the lazy first connect made inside setup.
  - **Outage segments:** C modes snapshot the counters at outage start and after recovery (the same probe answering from Redis again); `counters.json` carries `segments` (pre, outage, post) and `outside_outage`.
  - **Connection reuse (for the Notes' stall):** `server.tomcat.max-keep-alive-requests=-1` as a bench-time flag, recorded in `env.json`. The k6 script counts `new_connections` and `no_response`, and the runner groups k6's failed requests by endpoint and error. All report-only.
- **Regression test:** `scripts/tests/bench-validity.test.ps1` (10 checks; the BUG-017 checks use A-1's recorded counters).
  - **Red before:** the old rule, moved unchanged into `Get-InvalidationVerdict`, gives the same verdict as the console line:
    ```
    FAIL BUG-017 A-1: partial API failures leave the run valid : reasons=[API invalidations failed with Redis up (13.0)] report=
    FAIL A: the API attempted none -> invalid : reasons=[] report=
    7 failed
    ```
  - **Green after:** `PASS BUG-017 A-1: partial API failures leave the run valid`, `PASS BUG-017 A-1: API failures reported as count and ratio` (sent 3331, failed 13, `failed_ratio` 0.0039), `all passed`.
- **Decision Log impact:** D-146 amended (the validity rule, outage-segment snapshots, the gateway warm-up, the bench-time keep-alive flag).
- **Summary (one sentence):** the runner's mode-A rule invalidated a run for any invalidation failure with Redis up, including setup-time failures from the API's lazy first Redis connect; now only a service that sent none invalidates the run, partial failures are reported as count and ratio, and the gateway is warmed before the first snapshot.
- **Notes:**
  - **Context: the connection stall (an environment property, not a code defect; no entry of its own).** Every failed request in T15's first set was the same error:
    - **Scale:** 161 of 1,551,804 requests across all 12 runs failed with `dial: i/o timeout`, in bursts of 3–8 within 1–3 s, two or three bursts per run, in every mode. k6 gives up on a connection after 30 s, and the longest iteration is about 30.1 s in every run. In 10 runs, connections that did succeed took 11–19 s (the largest `http_req_connecting` value); a normal connect takes 14–28 ms.
    - **Not the API:** it logged nothing at those times, and connections that were already open never failed.
    - **Exposure:** Tomcat closes a keep-alive connection after 100 requests by default (nothing in `application.yml` overrides it). At about 700 requests/s that's roughly 1,100–1,500 new k6 connections per run, each crossing Docker Desktop's `host.docker.internal` forwarding. About 1% of them stalled.
    - **Effect:** five runs were invalid through `judged_incomplete`: A-1, A-3, B-1, B-2 and C-stopped-1. The seven valid runs had the same bursts; none happened to hit an owned (judged) read.
    - **Mitigation, in the same PR:** bench runs pass `server.tomcat.max-keep-alive-requests=-1`. The incomplete-judged-read rule is unchanged.
  - **Fix confirmed in the rerun (T15, 2026-12-05):** all 12 runs valid.
    - Every run opened 9 new connections (8 VUs plus setup's), with no failed requests and connects of at most 23.6 ms.
    - In 6 of the 12 runs the API's first Redis connect failed (`Redis CONNECT failed`), and the warm-up absorbed it before the first snapshot: 5 reads in 2.3–3.2 s.

---

### BUG-018 — The cache benchmark's evidence files can't give two of the report's §8.7 metrics: the judged-only hit rate and stale hits by account role

- **Found:** 2026-12-05 13:30 · M5 · T15, writing the benchmark report · branch `m5/t15-cache-benchmark-report` (the failing code is on `main`, from PR #85)
- **Status:** fixed
- **Component:** cache benchmark (`infra/k6/cache-benchmark.js`; the evidence files `scripts/bench-cache.ps1` keeps)
- **Property / invariant touched:** none. No production code is involved. D-146's report evidence: design doc §8.4 requires the hit rate "overall and judged-only", and T15's evidence files can't give the judged-only one.
- **Symptom:** the judged-only hit rate can't be computed for any run of T15's set (2026-12-05 12:36–13:19).
  - `docs/load-tests/raw/m5/A-1/k6-summary.json` has `"judged_reads": {"count":2018,"rate":11.063893382860892}` and nothing per `x_cache`. The same is true in all 12 runs.
  - k6's stdout (`k6.txt`) has only `judged_reads...................: 2018   11.063893/s`.
  - The API's counters (`ledger.balance.cache.read{result}`) count every balance read and can't separate judged reads from foreign ones.
  - **Stale hits by account role** (§8.7: "stale hits split by account role (customer, merchant)") can't be given either. The export has `"stale_hit": {"count":594,…}` for B-1 and nothing per role. The script never records the role: a stale read is counted with `counter.add(1, { x_cache: xCache })` only. In T15's set this matters for mode B's 1,562 stale hits. Modes A and C had none.
- **How detected:** computing the report's metrics from the committed evidence files while writing `docs/load-tests/m5-cache-benchmark.md`. The judged-only hit rate was found at 2026-12-05 13:30; the role split at 13:34, while checking the report against §8.7.
- **Reproduction:** `(Get-Content docs\load-tests\raw\m5\A-1\k6-summary.json -Raw | ConvertFrom-Json).metrics.PSObject.Properties.Name` lists `judged_reads` and no `judged_reads{x_cache:…}` sub-metric.
- **Time to diagnose:** confirmed at observation, from the export's metric list and the script.
- **Root cause:**
  - The script tags each judged read with its `X-Cache` value (`judgedReads.add(1, { x_cache: xCache })`, `infra/k6/cache-benchmark.js`), so the breakdown exists inside k6.
  - But `--summary-export` writes a tagged sub-metric only when a threshold references it, and the script declares thresholds only on `stale_miss` and `stale_bypass`. So the breakdown never reaches the evidence files.
  - For the role split there is no tag at all: `read()` knows whether the account is the VU's merchant, but the stale counters aren't tagged with it.
- **Why it wasn't caught earlier:** neither the T14 smoke runs nor the self-test computed the report's metrics from the evidence files. Each checked the stale counters and validity, whose totals are untagged. Nothing checked the harness against §8.7's list.
- **Fix:** harness only (`infra/k6/`, `scripts/`). Commit `ff093e6` on `m5/bug-018-judged-hit-rate-by-role` · PR #89, squash-merged to `main` as `3bac53f`.
  - **`infra/k6/cache-benchmark.js`:** judged reads and the three stale counters are tagged with `role` (`customer` / `merchant`, the owned account's role) as well as `x_cache`. Seven report-only thresholds (`count>=0`, always passing) reference the sub-metrics `judged_reads{x_cache:hit|miss|bypass}`, `judged_reads{role:customer|merchant}` and `stale_hit{role:customer|merchant}`, so `--summary-export` writes them. `judged_reads` is registered with a zero sample, like the stale counters.
  - **Checked in k6 2.3.0 before relying on it** (a scratch script): a thresholded sub-metric is exported even with no samples, as long as its parent metric is declared; a sub-metric matches by tag subset, so `{x_cache:hit}` counts samples that also carry `role`; a threshold on an undeclared metric aborts the run (exit 104). In the export, a threshold's `false` means it didn't fail.
  - **`scripts/bench-validity.ps1`:** `Get-JudgedBreakdown` reads the export: judged reads by `X-Cache` (with `other` = the remainder), the judged-only hit rate (hits / judged reads, 4 dp, HALF_EVEN), and judged reads and stale hits by role. It reports `recorded = false` and the missing names for an export without them (T15's).
  - **`scripts/bench-cache.ps1`:** `validity.json` gains `judged` (that breakdown) and the run log gets a line for it. Report-only, like the connection counts: a missing breakdown doesn't change validity.
- **Regression test:** `scripts/tests/bench-summary.test.ps1` (6 checks). It runs the self-test stub in stale mode and k6 with `--summary-export`, then reads the export with `Get-JudgedBreakdown` as the runner does. Needs Docker and Python, and never touches the real stack.
  - **Red before** (2026-12-05 14:27, `main`'s `cache-benchmark.js` with the new test and helper):
    ```
    PASS pre-fix export (T15 A-1): breakdown not recorded
    PASS self-test: k6 exit 99 (stale thresholds failed, as designed)
    breakdown: {"recorded":false,"missing":["judged_reads{x_cache:hit}","judged_reads{x_cache:miss}","judged_reads{x_cache:bypass}","judged_reads{role:customer}","judged_reads{role:merchant}","stale_hit{role:customer}","stale_hit{role:merchant}"]}
    FAIL self-test: breakdown recorded in the export : {"recorded":false,"missing":[...]}
    1 failed
    ```
  - **Green after:**
    ```
    breakdown: {"recorded":true,"judged_reads":339,"by_x_cache":{"hit":110,"miss":115,"bypass":114,"other":0},"hit_rate":"0.3245","by_role":{"customer":{"judged_reads":258,"stale_hit":14},"merchant":{"judged_reads":81,"stale_hit":0}},"stale_hit":14}
    PASS self-test: breakdown recorded in the export
    PASS self-test: judged reads by X-Cache add up (other = 0), each class seen
    PASS self-test: judged-only hit rate = hit / judged reads
    PASS self-test: judged reads by role add up, both roles seen
    PASS self-test: stale hits by role add up, some seen
    all passed
    ```
- **Decision Log impact:** none.
- **Summary (one sentence):** k6's summary export kept only untagged totals, because a tagged sub-metric is exported only when a threshold references it and the stale counters had no role tag; the script now tags role, declares the judged-only and by-role sub-metrics as report-only thresholds, and the runner writes them to `validity.json`.
- **Notes:**
  - T15's report says the judged-only hit rate wasn't recorded and gives the overall rate (from the API's counters, which match k6's read count exactly in A and B). It gives stale hits per run without the role split. No rerun: every published number comes from data the run recorded.
  - **Merchant stale hits were 0 in the first green run, and that's the stub, not the judge.** The stub advances its stale counter (every 7th balance read) and its `X-Cache` cycle in lockstep, so stale reads come strictly in the order hit, miss, bypass. Which role a hit-class stale read lands on then depends on how the two VUs' reads interleave. Checks:
    - a scratch copy that also exported stale misses and bypasses by role (not committed), SEED=42, 45 s: merchant stale miss 3, bypass 3, hit 0, so merchant staleness was detected;
    - the same copy at SEED=7 and SEED=1234 (30 s each): merchant stale hits 12 and 6;
    - the final run of the regression test, SEED=42: merchant stale hits 4 of 37 (`judged_reads` 819, hit rate 0.3443).

---

### BUG-019 — A malformed X-Api-Key header line is logged verbatim by Tomcat, key included

- **Found:** 2026-12-06 18:28 · M6 · Task T1 · branch `m6/t1-log-contract` (the behaviour is on `main`: reproduced at `4278eb7`, 18:29)
- **Status:** fixed
- **Component:** ledger-api (embedded Tomcat 11.0.24's request parser, default logging)
- **Property / invariant touched:** none of 1–7. D-049: "the key is never logged".
- **Symptom:** a request with a space before the colon in the key's header line (`X-Api-Key : SCRATCH-SECRET-KEY`) gets a 400, and the API's log contains the value. On `main` at `4278eb7`:
  ```
  2026-12-06T18:29:11.280-07:00  INFO 32472 --- [ledger-api] [o-auto-1-exec-1] o.apache.coyote.http11.Http11Processor   : Error parsing HTTP request header
  java.lang.IllegalArgumentException: The HTTP header line [X-Api-Key : SCRATCH-SECRET-KEY] does not conform to RFC 9112. The request has been rejected.
  ```
- **How detected:** manual check while writing the "never logged" list of `docs/observability/log-contract.md`: a scratch test (not committed) that sent the request over a raw socket to a `RANDOM_PORT` context, first on the branch, then in a clean worktree of `main`.
- **Reproduction:** start the API, then:
  ```powershell
  $c = [Net.Sockets.TcpClient]::new("localhost", 8080); $s = $c.GetStream()
  $b = [Text.Encoding]::ASCII.GetBytes("GET /v1/transactions HTTP/1.1`r`nHost: localhost`r`nX-Api-Key : SCRATCH-SECRET-KEY`r`nConnection: close`r`n`r`n")
  $s.Write($b, 0, $b.Length); [IO.StreamReader]::new($s).ReadToEnd(); $c.Close()
  ```
- **Time to diagnose:** the first path from the symptom's own log line. Both paths confirmed 2026-12-06 from Tomcat 11.0.24's bytecode and the regression test's runs, on the fix branch.
- **Root cause:** for a header line it can't parse, Tomcat 11.0.24 throws an `IllegalArgumentException` whose message quotes the line, and logs that exception from `org.apache.coyote.http11.Http11Processor` in two places:
  - `Error parsing HTTP request header`, through `UserDataHelper`. Its default, `INFO_THEN_DEBUG`, logs the first occurrence at INFO and later ones at DEBUG for 24 h. This is the line in the symptom.
  - `Error state [CLOSE_CLEAN] reported while processing request`, at DEBUG, from `AbstractProcessor.setErrorState`. It doesn't go through `UserDataHelper`, so `UserDataHelper.CONFIG` has no effect on it.
- **Why it wasn't caught earlier:** `ApiEdgeWebTest.apiKeyIsNeverLogged` uses MockMvc, which has no Tomcat and no HTTP parser. No test sent a malformed request to a real server.
- **Fix:** `LedgerApiApplication.hardenTomcatLogging()`, called from the class's static initializer, sets `UserDataHelper.CONFIG=NONE` and clears `SUPPRESSION_TIME` (0 would make Tomcat ignore `NONE`). `TomcatRequestDataLogFilter`, a Logback turbo filter, drops everything below INFO from `Http11Processor` and `Http11InputBuffer`. Commits `230b86f` and `b743ab0` (TRACE) on `m6/t1b-bug-019-header-log` · PR #93.
- **Regression test:** `Bug019HeaderLoggingTest` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/`): two malformed requests with Tomcat's loggers at default level, then two malformed and one valid request at DEBUG and at TRACE.
  - **Red before:** with no filter and `CONFIG` at Tomcat's default (`INFO_THEN_DEBUG`), 2026-12-06, the key was in the log for the first request at default level and for both requests with `org.apache.coyote` at DEBUG:
    ```
    [default level, first request: log lines with the key]
    [coyote at DEBUG, first request: log lines with the key]
    [coyote at DEBUG, second request: log lines with the key]
    ```
  - With `CONFIG=NONE` alone, both DEBUG requests still failed, through the `setErrorState` line.
  - **Green after:** `Tests run: 2, Failures: 0, Errors: 0, Skipped: 0`.
- **Decision Log impact:** D-176.
- **Summary (one sentence):** Tomcat quoted a malformed `X-Api-Key` header line in two parse-error log lines, one at INFO and one at DEBUG, and every request's raw bytes at TRACE; its own switch turns off the first, and a Logback filter on two loggers drops the other two.
- **Notes:**
  - **A third path, at TRACE, is closed in the same PR.** With `org.apache.coyote` at TRACE, `Http11InputBuffer` logs the raw bytes it receives, valid requests included (`Received [GET /v1/transactions HTTP/1.1\r\nHost: localhost\r\nX-Api-Key : test-only-key-alpha…`). Found 2026-12-07 in a scratch run of the regression test at TRACE.
  - `org.springframework.web` at DEBUG or TRACE logs bodies, and at TRACE the `Idempotency-Key`, but not the API key. The shipped levels don't log any of it, so D-156's contract states it and there is no bug entry.
  - Tomcat's own message says later parse errors go to DEBUG. In the same run, a second malformed request (an illegal character in the query string) also got a 400 and was not logged.

### BUG-020 — A worker that can't reach the broker at startup never closes its Kafka consumer, and aiokafka logs an error about it

- **Found:** 2026-12-07 13:25 · M6 · Task T2b · branch `m6/t2b-worker-stdlib-logging` (the behaviour is on `main`: reproduced at `a9cc2c7`, 13:26)
- **Status:** fixed
- **Component:** settlement-worker (`consumer.py`, `_consume`)
- **Property / invariant touched:** none of 1–7. The exit code (1) and `worker_stopped` (`broker_unavailable`) are right.
- **Symptom:** besides aiokafka's connection error, a second error about the worker's own consumer. On `main` at `a9cc2c7`, on stderr:
  ```
  Unable connect to "127.0.0.1:9": [WinError 1225] The remote computer refused the network connection
  Unclosed AIOKafkaConsumer
  consumer: <aiokafka.consumer.consumer.AIOKafkaConsumer object at 0x00000269FDD2B770>
  ```
- **How detected:** the first run of `test_worker_stdlib_logging.py`, which puts library output on stdout (D-178) and expected one line from the `asyncio` logger: `assert 2 == 1`. Until then the line went to stderr, which no test of this path read.
- **Reproduction:** start the worker with `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9` and a reachable database.
- **Time to diagnose:** about 1 min for the consumer (13:25 → reproduced on `main` at 13:26). The other leaks were found by the T2c audit, 14:15.
- **Root cause:** `_consume` created the consumer and the DLQ producer and then started both in one `try`. Its `except KafkaError` stopped the producer and closed the DB connection, but never stopped the consumer, and nothing handled any other exception. `run()` had the same gap: until its `try` around `_consume`, each expected failure closed the DB connection by hand and an unexpected one closed nothing. Measured on `main` at `b70a579` with ResourceWarnings on:

  | Startup exit | Left open |
  |---|---|
  | Unreachable broker | consumer |
  | Broker lost between the producer's and the consumer's start | consumer, with its connection |
  | Malformed `KAFKA_BOOTSTRAP_SERVERS` (`ValueError`) | consumer, DLQ producer, DB connection |
  | Unexpected error in the system-account lookup | DB connection |
  | Unexpected error after `/metrics` is up, before the consumer | DB connection, metrics server, Redis client |
  | Unexpected error creating the DLQ producer | consumer, DB connection |
  | Unreachable DB, refused role, metrics port in use | nothing |
- **Why it wasn't caught earlier:** the tests of this path checked the exit code and the events, which were right. aiokafka's line went to stderr, and ResourceWarnings are off by default.
- **Fix:** each resource is registered for release as soon as it exists (`_Resources` in `consumer.py`), so every exit after that releases it. All closes share one 5 s deadline; one that fails or runs out of time is logged and the rest still run. Commits `bb5587e` and `9a23381` (the shared deadline, replacing 5 s per close) on `m6/t2c-bug-020-startup-cleanup` · PR #96.
- **Regression test:** `tests/integration/test_startup_cleanup.py` (real worker processes with ResourceWarnings on), and `test_worker_stdlib_logging.py` without its BUG-020 filter. Red on `b70a579`'s code: 8 failed, 3 passed (the 3 exits that left nothing open). Green with the fix. `tests/unit/test_bounded_close.py` covers the deadline.
- **Decision Log impact:** new row D-179.
- **Summary (one sentence):** A worker that failed during startup left its Kafka consumer, and on unexpected errors also its DB connection and other resources, unclosed; every startup exit now releases all of them within a time limit.
- **Notes:** the audit also found BUG-021 and BUG-022.

---

### BUG-021 — A running worker told to stop while the broker doesn't answer takes 40 s to exit

- **Found:** 2026-12-07 14:16 · M6 · Task T2c · branch `m6/t2c-bug-020-startup-cleanup` (the behaviour is on `main`: measured at `b70a579`)
- **Status:** fixed
- **Component:** settlement-worker (`consumer.py`, `_consume`)
- **Property / invariant touched:** none of 1–7. The exit code (0) and `worker_stopped` are right.
- **Symptom:** the exit took 40.8 s, against 1.1 s with the broker answering:
  ```
  aiokafka.consumer.group_coordinator/error: Error sending LeaveGroupRequest to node 1 [[Error 7] RequestTimedOutError] -- marking coordinator dead
  aiokafka.consumer.group_coordinator/error: LeaveGroup request failed: [Error 7] RequestTimedOutError
  ```
- **How detected:** manual check, the T2c audit of how the worker closes its resources.
- **Reproduction:** start the worker, wait for `partitions_assigned`, `docker pause` the broker, then stop the worker.
- **Time to diagnose:** none needed beyond the first run: the lines above name the request.
- **Root cause:** `_consume`'s `finally` awaited `consumer.stop()` with no limit. aiokafka's `stop()` sends LeaveGroup and waits for the answer until its 40 s request timeout.
- **Why it wasn't caught earlier:** the stop test with a paused server (`test_connection_loss.py`, case g) pauses only Postgres.
- **Fix:** every close, the running consumer's included, is under one 5 s shutdown deadline (D-179). Commit `9a23381` on `m6/t2c-bug-020-startup-cleanup` · PR #96.
- **Regression test:** `test_connection_loss.py::test_a_stop_while_the_broker_and_the_database_are_paused_meets_one_deadline` (case h). Red before the fix (2026-12-07 17:35, `assert 45.72009770013392 <= (5 + 3)`); green after, 5.28 s.
- **Decision Log impact:** new row D-179.
- **Summary (one sentence):** A stop waited up to 40 s for a broker that didn't answer; the whole shutdown now has one 5 s deadline.
- **Notes:** with the broker paused, a stop doesn't complete LeaveGroup: the broker drops the member on heartbeat expiration, so the partitions move after the session timeout, and an uncommitted record is redelivered and goes through dedup (the heartbeat expiration was observed in 3 runs on main after #96, with an idle worker, so without a redelivery).

---

### BUG-022 — A malformed KAFKA_BOOTSTRAP_SERVERS crashes the worker with exit 1 instead of config_invalid, exit 2

- **Found:** 2026-12-07 14:15 · M6 · Task T2c · branch `m6/t2c-bug-020-startup-cleanup` (the behaviour is on `main`: measured at `b70a579`)
- **Status:** fixed
- **Component:** settlement-worker
- **Property / invariant touched:** none of 1–7. D-109: bad configuration exits 2.
- **Symptom:** with `KAFKA_BOOTSTRAP_SERVERS=localhost:notaport` the worker exits 1 with `worker_crashed`, error `ValueError: invalid literal for int() with base 10: 'notaport'`. Expected: `config_invalid` and exit 2.
  The red run on `main`'s code (18:14) showed two more symptoms, both with exit 1 and `broker_unavailable`:
  - With user info in the value, the password is in the log:
    ```
    Unable connect to "user:hunter2@broker.invalid:9092": [Errno 11003] getaddrinfo failed
    broker_unavailable: KafkaConnectionError: Unable to bootstrap from [('user:hunter2@broker.invalid', 9092, <AddressFamily.AF_UNSPEC: 0>)]
    ```
  - With an empty entry (`broker.invalid:9092,,broker.invalid:9093`), the worker tries port 9092 on its own machine:
    ```
    Unable connect to ":9092": [WinError 1225] The remote computer refused the network connection
    ```
- **How detected:** manual check, the T2c audit of the worker's startup exits.
- **Reproduction:** start the worker with that value and a reachable database.
- **Time to diagnose:** none needed beyond the first run: the traceback ends in aiokafka's address parsing.
- **Root cause:** `Config.from_env` only required `KAFKA_BOOTSTRAP_SERVERS` to be non-empty. aiokafka parses it later, when the DLQ producer starts, after the DB connection and `/metrics` are open. A port that isn't a number raises `ValueError`, which nothing there treats as configuration. Other malformed values were used as they were and ended as `broker_unavailable`, exit 1.
- **Why it wasn't caught earlier:** the configuration tests had no case for this variable.
- **Fix:** the configuration checks the format and refuses anything else with `config_invalid`, exit 2, before anything is opened. The message never echoes the value. Commit `b204282` on `m6/t2e-bug-022-bootstrap-config` · PR #97.
- **Regression test:** `test_startup_cleanup.py::test_malformed_broker_address` (7 values, real worker processes) and `test_config.py::test_bootstrap_servers_rejected`; `test_bootstrap_servers_value_is_never_printed` covers the password. Red on `3211f55`'s code (2026-12-07 18:14): 29 failed, every worker process with `assert 1 == 2`. Green with the fix.
- **Decision Log impact:** new row D-180.
- **Summary (one sentence):** A malformed broker list got past the configuration check and failed later with exit 1; it is now refused when the configuration loads, with exit 2.
- **Notes:** the fix left a gap, IPv6 zone ids; see BUG-023.

---

### BUG-023 — POSTGRES_HOST or WORKER_METRICS_HOST with an empty host label crashes the worker with exit 1

- **Found:** 2026-12-07 18:16 · M6 · Task T2e · branch `m6/t2e-bug-022-bootstrap-config` (the branch doesn't change how either variable is handled, so `main` at `3211f55` does the same)
- **Status:** fixed
- **Component:** settlement-worker
- **Property / invariant touched:** none of 1–7. D-109: bad configuration exits 2. D-113: a metrics host that can't be bound is invalid configuration.
- **Symptom:** with either variable set to `a..invalid`, the worker exits 1 with `worker_crashed`:
  ```
  UnicodeEncodeError: 'idna' codec can't encode character '\x2e' in position 2: label empty
  ```
  The red run of the T2f tests on `main`'s code (`40a3152`, 19:28) showed three more symptoms:
  - **A gap left by BUG-022's fix (#97).** D-180's check accepted any text as an IPv6 zone id, so `KAFKA_BOOTSTRAP_SERVERS=[::1%a..b]:9` still crashed the worker: exit 1, `worker_crashed`. See BUG-022.
    ```
    UnicodeEncodeError: 'idna' codec can't encode character '\x2e' in position 6: label empty
    ```
  - **A password in the log.** `WORKER_METRICS_HOST=http://user:secret@metrics.invalid` exited 2, but `config_invalid` printed the user info:
    ```
    cannot serve metrics on http://user:secret@metrics.invalid:0: [Errno 11003] getaddrinfo failed
    ```
  - **A malformed Redis host accepted**, although D-137 requires `redis://host[:port]`. With `REDIS_URL=redis://a..invalid:6379` the worker opened `/metrics` and went on to the (unreachable) broker, exit 1:
    ```
    broker_unavailable: KafkaConnectionError: Unable to bootstrap from [('127.0.0.1', 9, <AddressFamily.AF_INET: 2>)]
    ```
    In the 18:16 check, with reconciliation on, the same value showed up only as `reconciliation_lock_unavailable`, `redis.exceptions.ConnectionError`.

  The integer settings had the same two faults, found at 20:03 in review of PR #98:
  - `WORKER_METRICS_PORT=secret-not-a-port` exited 2, but `config_invalid` printed the text.
  - `WORKER_METRICS_PORT` set to 5000 digits crashed the worker, exit 1, `worker_crashed`:
    ```
    ValueError: Exceeds the limit (4300 digits) for integer string conversion: value has 5000 digits; use sys.set_int_max_str_digits() to increase the limit
    ```
- **How detected:** manual check, while fixing BUG-022, which had the same crash for `KAFKA_BOOTSTRAP_SERVERS`. `REDIS_URL` doesn't have it.
- **Reproduction:** start the worker with `WORKER_METRICS_HOST=a..invalid` and a reachable database.
- **Time to diagnose:** none needed beyond the first run: the cause was known from BUG-022.
- **Root cause:** `Config.from_env` only required both values to be non-empty. Python encodes a host name with its IDNA codec before resolving it, and an empty or over-long label raises `UnicodeEncodeError`. That is a `ValueError`, not an `OSError`, so neither the DB connect nor the metrics bind treated it as a bad address.
- **Why it wasn't caught earlier:** the configuration tests covered only an empty `WORKER_METRICS_HOST`, and BUG-022's fix covered only its own variable.
- **Fix:** `POSTGRES_HOST`, `WORKER_METRICS_HOST`, `REDIS_URL`'s host and `KAFKA_BOOTSTRAP_SERVERS` go through one host check when the configuration loads, and IPv6 zone ids are refused. Integer settings accept at most 20 digits and show the value only if it parsed. Commits `66eb19f` and `61aee98` (integers) on `m6/t2f-bug-023-host-config` · PR #98.
- **Regression test:** `tests/integration/test_host_settings.py` (real worker processes) and `test_config.py::test_host_rejected`. Red on `main`'s code: 6 of the 10 processes failed; the other 4 values were already refused. The integer cases (`test_integer_message_shows_only_a_parsed_value` and two more processes) were red on `2aaece9`: 8 failed. Green with the fixes.
- **Decision Log impact:** D-180 amended.
- **Summary (one sentence):** A malformed host name in `POSTGRES_HOST` or `WORKER_METRICS_HOST` crashed the worker with exit 1; every host-valued setting is now checked when the configuration loads, with exit 2.
- **Notes:**

---

### BUG-024 — RedisOutageTest.flushed expects a cache miss while the gateway may still be bypassing Redis

- **Found:** 2026-12-07 21:00 · M6 · planning T4 · a scratch copy of `main` at `d94f532` with T4's prototype applied (the prototype changes neither this test nor the Redis gateway)
- **Status:** fixed
- **Component:** ledger-api tests
- **Property / invariant touched:** none of 1–7.
- **Symptom:** `RedisOutageTest.flushed` failed once in a full ledger-api run:
  ```
  org.opentest4j.AssertionFailedError:
  [flushed: K0 is a miss (Redis lost it)]
  expected: 1.0
   but was: 0.0
  	at dev.aryanyeole.ledgerapi.accounts.RedisOutageTest.recover(RedisOutageTest.java:428)
  	at dev.aryanyeole.ledgerapi.accounts.RedisOutageTest.flushed(RedisOutageTest.java:233)
  ```
  The last gateway line before it, at 21:00:24.858:
  ```
  Redis EVAL failed (RedisCommandTimeoutException); reads, populates and the lease bypass Redis for 1000 ms
  ```
- **How detected:** a local full-suite run on a slow machine: 11:47 min, against about 4 normally.
- **Reproduction:** make a gateway command time out (`CLIENT PAUSE 500`), then replay a key whose Redis entry was flushed within the next second. The replay is counted as a bypass, not a miss.
- **Time to diagnose:** a few minutes, from the gateway line just before the failure.
- **Root cause:** after a failed command the gateway skips Redis for 1 s (D-137). `flushed` checked recovery straight after its burst, without waiting for that second to pass; `paused` already waited.
- **Why it wasn't caught earlier:** `flushed` never takes Redis down, so it fails only when a command happens to exceed the 100 ms timeout, which takes a loaded machine.
- **Fix:** `flushed` waits for the gateway before checking recovery. Commit `24541db` on `m6/t3b-bug-024-flushed-wait` · PR #100.
- **Regression test:** `RedisOutageTest.flushedRecoveryWaitsOutAGatewayBypass`. Red without the wait (2026-12-07 21:31): `expected: 1.0 but was: 0.0`. Green with it.
- **Decision Log impact:** none.
- **Summary (one sentence):** A test expected a cache miss while the gateway could still be skipping Redis after a timeout; it now waits for the gateway first.
- **Notes:**

### BUG-025 — test_reconciliation_lock.py's Redis-back spacing check counts a fail-open run

- **Found:** 2026-12-21 10:54 · M6 · T8 (`m6/t8-reconciler-gauges`, uncommitted T8 changes; none touches the lease, its bypass or this test's case (4))
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/reconciliation/test_reconciliation_lock.py`, case (4))
- **Property / invariant touched:** none of 1–7.
- **Symptom:** `test_with_redis_stopped_every_worker_runs_then_spacing_returns` failed on its Redis-back spacing assertion:
  ```
  >           assert min(gaps) >= TTL_MS - EPSILON_MS, gaps
  E           AssertionError: [3049.51, 537.605]
  E           assert 537.605 >= (3000 - 300)
  E            +  where 537.605 = min([3049.51, 537.605])

  tests\reconciliation\test_reconciliation_lock.py:326: AssertionError
  ```
  Captured: `RECONCILE_LOCK redis-down windowS=4.0 perWorker(index, realAttempts, bypassed, runs)=[(0, 3, 13, 16), (1, 3, 13, 16), (2, 3, 13, 16)]`, `RECONCILE_LOCK redis-back gapsMs=[3050, 538]`.
  The three runs compared are worker 0's runs 67, 80 and 81 (as_of 17:54:00.092Z, 17:54:03.142Z, 17:54:03.679Z). Run 81 failed open: worker 0 logged `reconciliation_lock_unavailable` for it at 17:54:03.630Z with `exception_class: redis.exceptions.TimeoutError`, more than 7 s after Redis had been restarted and answered a PING; runs 82–84 followed inside the 1 s bypass (`exception_class: null`).
- **How detected:** local pre-push run for T8 on Windows (12th Gen i5-1240P): `pytest tests/unit tests/reconciliation tests/integration/test_reconcile_snapshot.py tests/negative_controls/test_two_query_reconciliation.py`, 1 failed, 527 passed in 476.65 s.
- **Reproduction:** not yet attempted. Expected: make one lease SET exceed the 300 ms bound (`LEASE_BOUND_MS`) during case (4)'s Redis-back window.
  Done 2026-12-21 11:04 with the regression test below: pausing the Redis container for 1 s (`PAUSE_MS`) after Redis returns makes every worker's next lease SET time out, and the old check fails every time.
- **Time to diagnose:** about 10 minutes, from the workers' own `.out.jsonl` logs.
- **Root cause (confirmed by the regression test):** the module docstring says a lease SET that times out makes that tick fail open and run (D-144), "designed behaviour, reported but not held to the lease's claims", and cases (1)–(3) assert over lease-holding runs only. Case (4)'s Redis-back spacing check uses every `reconciliation_completed` after `settle`, fail-open runs included, so one SET over 300 ms on a loaded machine fails it.
- **Why it wasn't caught earlier:** it needs a lease SET to exceed 300 ms after Redis is back; CI and earlier local runs didn't hit one.
- **Fix:** case (4)'s Redis-back spacing check counts lease-holding runs only, the filter cases (1)–(3) use. Any run less than a lease period after a lease-holding run must have a `reconciliation_lock_unavailable` line, so a fail-open run is still visible and checked. Commit `c59f294` on `m6/t8b-bug-025-lock-case-4` · PR #105.
- **Regression test:** `test_with_redis_stopped_every_worker_runs_then_spacing_returns`, case (4). After the first lease-holding run past the settle point, the test pauses Redis for 1 s (`PAUSE_MS`, over the 300 ms SET bound plus a 200 ms tick, D-129), and asserts that at least one lease SET timed out.
  Red (2026-12-21 11:04): the old check over every run, with the pause kept, applied and reverted by `mutate.py` (file restored byte-identical):
  ```
  RECONCILE_LOCK redis-back gapsMs=[267, 16, 48, 149, 18, 49, 148, 16, 47, 157, 9, 47, 158, 0]
  E           AssertionError: [266.87699999999995, 16.371, 48.126000000000005, 149.235, 18.198, 48.936, ...]
  E           assert 0.0 >= (3000 - 300)
  tests\reconciliation\test_reconciliation_lock.py:335: AssertionError
  1 failed in 46.99s
  ```
  Green (2026-12-21 11:03, and again in the 11:07 run alongside the unit tests):
  ```
  RECONCILE_LOCK redis-back gapsMs=[3003, 3030] failOpen=[(0, 66, 'redis.exceptions.TimeoutError'), (1, 66, 'redis.exceptions.TimeoutError'), (2, 66, 'redis.exceptions.TimeoutError'), (0, 67, None), ...]
  1 passed in 55.02s
  ```
- **Decision Log impact:** none.
- **Summary (one sentence):** A test held fail-open runs to the lease's spacing after Redis came back; it now checks spacing over lease-holding runs only, and requires every run in between to log `reconciliation_lock_unavailable`.
- **Notes:**

### BUG-026 — test_reconciliation_lock.py's dead-holder case assumes the kill lands before the lease it read expires

- **Found:** 2026-12-21 11:07 · M6 · BUG-025's fix (`m6/t8b-bug-025-lock-case-4`, uncommitted case (4) changes; case (3) is as on `main`)
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/reconciliation/test_reconciliation_lock.py`, case (3))
- **Property / invariant touched:** none of 1–7.
- **Symptom:** `test_a_dead_holders_lease_blocks_until_it_expires` failed:
  ```
  E           AssertionError: the dead holder's lease must still block the survivors
  E           assert []

  tests\reconciliation\test_reconciliation_lock.py:277: AssertionError
  ```
  Captured: `RECONCILE_LOCK dead-holder value=25912:bea59c8e-df9e-49c4-b665-a75284f71859 pttlMs=2246 expiryToFirstSurvivorRunMs=3357 survivorSkipsBeforeExpiry=0 failOpen=[]`.
  From the workers' logs: every worker logged `reconciliation_lock_unavailable` between 18:06:49Z and 18:06:56Z (lease SETs timing out), so most runs failed open. The first lease-holding run after the start was worker 1's run 10 (18:06:55.406Z); the test read the lease (PTTL 2246 ms, expiry about 18:06:58.4Z) and killed worker 1, but worker 1 completed run 22 holding a new lease at 18:06:58.413Z and its last line is at 18:07:00.099Z: the kill (`taskkill /F /T`) landed after the lease it had read expired, so `killed_at` > `expiry` and the skip window `[killed_at, expiry]` was empty.
- **How detected:** local run for BUG-025's fix on Windows (12th Gen i5-1240P): `pytest tests/unit tests/reconciliation/test_reconciliation_lock.py`, 1 failed, 500 passed in 157.36 s.
- **Reproduction:** not yet attempted. Expected: delay the kill past the read lease's expiry (a slow `taskkill`, or lease SETs timing out around the read).
  Done 2026-12-21 11:34: a test-only `time.sleep(TTL_MS / 1000 + 0.5)` (3.5 s, longer than any PTTL) between case (3)'s read and its kill fails it every time, with the same empty window.
- **Time to diagnose:** about 10 minutes, from the workers' `.out.jsonl` logs.
- **Root cause (confirmed by the regression test):** case (3) reads the holder's lease, then kills the holder, and assumes the kill happens before that lease expires. Nothing checks it: when the kill is late, the holder renews the lease and the survivors' skips all fall before `killed_at`.
- **Why it wasn't caught earlier:** it needs the read-to-kill time to exceed the remaining PTTL (here about 2.2 s); CI and earlier local runs were faster.
- **Fix:** case (3) kills the worker whose lease-holding run comes first after the start, right after that run. It then reads the lease after the kill, with one MULTI/EXEC GET + PTTL on the test's own connection. The value must name the killed worker: the test host's name, and a pid `taskkill` reports terminating (on Windows the launcher's child, which writes the lease) or the process's own pid elsewhere. PTTL must be at least `MIN_PTTL_MS` = 1500 ms (the 1 s bypass + a 200 ms tick + the 300 ms SET bound). Either failure has a clear message, and there are no retries. Expiry is the host time just before the read was sent, plus PTTL. Before it, each survivor run must be a skip or a fail-open run with its `reconciliation_lock_unavailable` line (BUG-025's rule), with at least one skip; after it, the existing takeover checks. Commit `8370917` on `m6/t8c-bug-026-lock-case-3` · PR #106.
- **Regression test:** `test_a_dead_holders_lease_blocks_until_it_expires`, case (3). Red evidence was applied and reverted by `mutate.py` (file restored byte-identical each time).
  Red (2026-12-21 11:34): the old case (3), with a test-only delay of `TTL_MS / 1000 + 0.5` s between its lease read and the kill:
  ```
  RECONCILE_LOCK dead-holder value=22908:d2458798-fae8-438b-b951-2339dd82f2f8 pttlMs=2897 expiryToFirstSurvivorRunMs=3085 survivorSkipsBeforeExpiry=0 failOpen=[]
  E           AssertionError: the dead holder's lease must still block the survivors
  E           assert []
  tests\reconciliation\test_reconciliation_lock.py:278: AssertionError
  1 failed in 32.58s
  ```
  Green (2026-12-21 11:35), the fixed case (3):
  ```
  RECONCILE_LOCK dead-holder worker=2 value=10088:b7aa1bfe-03d7-4f65-9d31-f75e14baa2ce pttlMs=2455 killToReadMs=5 expiryToFirstSurvivorRunMs=88 survivorSkipsBeforeExpiry=22 failOpen=[]
  1 passed in 28.65s
  ```
  Green (2026-12-21 11:36), the fixed case (3) with the same 3.5 s delay right before its kill. The worker took the lease again during the delay, so the lease read after the kill was its own; had a survivor taken it, the value check would have failed with its message, not with an empty window:
  ```
  RECONCILE_LOCK dead-holder worker=2 value=32324:0e0ec396-b203-4887-900f-aebd75aa832d pttlMs=2018 killToReadMs=4 expiryToFirstSurvivorRunMs=123 survivorSkipsBeforeExpiry=18 failOpen=[]
  1 passed in 30.99s
  ```
- **Decision Log impact:** none.
- **Summary (one sentence):** A test read a holder's lease and then killed it, assuming the kill would land before that lease expired; it now kills the holder right after its own lease-holding run, then reads the lease after the kill and checks that it is still the dead worker's.
- **Notes:**

### BUG-027 — test_reconciliation_lock.py's dead-holder case fails when the hard kill takes longer than the holder's lease has left

- **Found:** 2026-12-21 12:01 · M6 · T8 (`m6/t8-reconciler-gauges` after merging `main` at `eafbf51`, merge commit `11e0fe8`; case (3) is as on `main`, BUG-026's fix)
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/reconciliation/test_reconciliation_lock.py`, case (3))
- **Property / invariant touched:** none of 1–7.
- **Symptom:** `test_a_dead_holders_lease_blocks_until_it_expires` failed on its check that the lease read after the kill names the killed worker:
  ```
  E           AssertionError: the lease read after the kill must name the killed worker 0 (DESKTOP-5V4VN5T:[2288, 32044]); got 'DESKTOP-5V4VN5T:4460:75a53d07-66b7-481f-9a68-9b9022f24230', PTTL 2245 ms: the kill landed after its lease expired

  tests\reconciliation\test_reconciliation_lock.py:286: AssertionError
  ```
  From the workers' logs:
  - Worker 0's run 14 was lease-holding and completed at 19:01:08.546Z (as_of 19:01:08.510Z). It was the first lease-holding run after the start, so worker 0 was the one killed.
  - Worker 0 kept logging `reconciliation_skipped` until 19:01:11.976Z (run 27), 3.43 s after that run. The process was still alive, and its lease (set about 19:01:08.5Z, PX 3000) expired while it lived.
  - Worker 2 took the next lease and completed run 25 at 19:01:11.929Z (as_of 19:01:11.851Z, duration 298 ms). With PTTL 2245 ms, the read was at about 19:01:12.38Z.
  - The survivors only skipped until worker 2's run: the lease worked; the kill was late.
  - The test doesn't record when it saw run 14 or how long `taskkill /F /T` took, so the 3.43 s can't yet be split between detection and the kill.
- **How detected:** local rerun after merging `main` into T8, on Windows (12th Gen i5-1240P): `pytest tests/unit tests/reconciliation/test_reconciliation_lock.py`, 1 failed, 506 passed in 139.59 s. The other lock cases passed (contention; spacing `gapsMs=[2994, 3038, 2996, 3061, 3006]`; Redis-back `gapsMs=[3043, 3034]`; (6)). The same case passed in BUG-026's runs at 11:35, 11:36 and 11:38 (`killToReadMs` 4–5) and on CI for #106.
- **Reproduction:** not yet attempted. Expected: hold the kill until the holder's lease has expired (a test-only delay longer than the lease's remaining time before `_kill_hard`), with a survivor winning the next lease.
  Done 2026-12-21 12:18 with a test-only 1.6 s delay before the kill at the 3 s lease: the holder's lease is still live but under `MIN_PTTL_MS` when read, so the PTTL check fails every time.
- **Time to diagnose:** about 10 minutes, from the workers' `.out.jsonl` logs (`pytest-284/reconciliation-lock0`).
- **Root cause (confirmed by the regression test):** BUG-026's fix made a late kill fail with a clear message instead of an empty window, but case (3) still needs the holder to die within its lease's remaining time: about 3 s minus the run, minus `MIN_PTTL_MS` (1500 ms), so roughly 1.4 s at TTL 3000. On this machine the holder outlived its run by 3.43 s.
- **Why it wasn't caught earlier:** BUG-026's local runs and #106's CI run killed the holder in well under a second. This run's kill (or its detection) took about 3.4 s, as in BUG-026's original failure.
- **Fix:** case (3)'s workers run with `RECONCILE_LOCK_TTL_MS=10000` (`DEAD_HOLDER_TTL_MS`), leaving about 8.4 s for noticing the run and the kill. That still satisfies D-144's bound with this module's DB settings (≥ 2 × 1000 + 1000 = 3000 ms). `_kill_hard` returns when the kill was issued and how long the kill call took. Case (3)'s output line and its holder and PTTL failure messages carry `runAt`, `seenAt`, `killIssuedAt`, `taskkillMs` (`sigkillMs` off Windows), `exitedAt`, `readAt` and `pttlMs`. Commit `1e31def` on `m6/t8d-bug-027-lock-case-3-margin` · PR #107.
- **Regression test:** `test_a_dead_holders_lease_blocks_until_it_expires`, case (3), with a test-only 1.6 s delay before the kill, applied and reverted by `mutate.py` (file restored byte-identical each time).
  Red (2026-12-21 12:18): main's case (3), at the 3 s lease:
  ```
  E           AssertionError: the killed worker's lease had 777 ms left when read after the kill; case (3) needs at least 1500 ms so that every survivor makes a real SET attempt before it expires
  E           assert 777 >= 1500
  tests\reconciliation\test_reconciliation_lock.py:288: AssertionError
  1 failed in 41.60s
  ```
  Green (2026-12-21 12:20): the fixed case (3), at the 10 s lease:
  ```
  RECONCILE_LOCK dead-holder worker=0 value=32248:9aff58a3-5e21-4b5e-ac9c-7c73aefafd64 ttlMs=10000 runAt=2026-12-21T19:20:15.309840+00:00 seenAt=2026-12-21T19:20:15.385284+00:00 killIssuedAt=2026-12-21T19:20:16.985493+00:00 taskkillMs=521 exitedAt=2026-12-21T19:20:17.506981+00:00 readAt=2026-12-21T19:20:17.511611+00:00 pttlMs=7779 killToReadMs=5 expiryToFirstSurvivorRunMs=153 survivorSkipsBeforeExpiry=72 failOpen=[]
  1 passed in 74.55s
  ```
  In the 12:23 module run without the delay, case (3) passed with `seenAt` 1974 ms after `runAt`, `taskkillMs=4030` and `pttlMs=3568`. That is about 6 s from the run to the read, which would have failed at the 3 s lease.
- **Decision Log impact:** none.
- **Summary (one sentence):** At the 3 s lease, case (3) gave the hard kill only about 1.4 s, and a slow `taskkill /F /T` exceeded it; the case now runs its workers with a 10 s lease and records the kill's timing.
- **Notes:**

### BUG-028 — test_reconciliation_lock.py's Redis-stopped case fails when a worker's first Postgres connect, made during the outage, exceeds its 1 s bound

- **Found:** 2026-12-21 12:23 · M6 · BUG-027's fix (`m6/t8d-bug-027-lock-case-3-margin`, uncommitted case (3) changes; case (4) and `_clean` are as on `main` at `eafbf51`)
- **Status:** fixed
- **Component:** settlement-worker tests (`tests/reconciliation/test_reconciliation_lock.py`, case (4), via `_clean`)
- **Property / invariant touched:** none of 1–7.
- **Symptom:** `test_with_redis_stopped_every_worker_runs_then_spacing_returns` passed all its own assertions and then failed in `_clean`:
  ```
  E               AssertionError: reconciliation_failed:
  ...
  E               assert [{'run_id': 6...': None, ...}] == []
  E                 Left contains 2 more items, first extra item: {'run_id': 6, 'error_class': 'Transient', 'error': 'TimeoutError: ', 'correlation_id': None, ...}

  tests\reconciliation\test_reconciliation_lock.py:192: AssertionError
  ```
  Captured: `RECONCILE_LOCK redis-down windowS=4.0 perWorker(index, realAttempts, bypassed, runs)=[(0, 3, 12, 15), (1, 3, 12, 15), (2, 3, 12, 15)]`, `RECONCILE_LOCK redis-back gapsMs=[3143, 3017] failOpen=[(2, 75, 'redis.exceptions.TimeoutError'), (1, 77, 'redis.exceptions.TimeoutError'), (0, 81, 'redis.exceptions.TimeoutError'), ...]`.
  From the workers' logs:
  - Only worker 0 had run before Redis was stopped (run 1, 19:22:38.707Z). Workers 1 and 2 had skipped, so neither had opened its reconciler's Postgres connection yet.
  - With Redis stopped, each failed open and then logged `reconciliation_failed` `Transient` `TimeoutError: ` about 1.0–1.2 s later:
    - worker 2: run 4, lock unavailable at 19:22:40.020Z, failed at 41.034Z; run 5, unavailable at 41.361Z, failed at 42.434Z.
    - worker 1: run 6, unavailable at 40.067Z, failed at 41.261Z; run 7, unavailable at 41.876Z, failed at 42.879Z.
  - Their next runs completed: worker 2's run 6 in 751 ms, worker 1's run 8 in 626 ms, connect included.
  - The reconciler's connect is bounded by `WORKER_DB_COMMAND_TIMEOUT_MS` (1000 here, `Reconciler.connect`), and an expired connect raises a bare `TimeoutError`.
  - The machine was heavily loaded: in the same run, case (3)'s `taskkill /F /T` took 4030 ms, and it saw the holder's run 1974 ms after the run completed.
- **How detected:** local run for BUG-027's fix on Windows (12th Gen i5-1240P): `pytest tests/unit tests/reconciliation/test_reconciliation_lock.py`, 1 failed, 500 passed in 142.52 s. Case (4) passed in BUG-025's, BUG-026's and BUG-027's earlier runs today, and on CI for #105 and #106.
- **Reproduction:** not yet attempted. Expected: make a worker's first reconciler connect exceed 1000 ms while Redis is stopped (for example, workers that have only skipped before the stop, on a loaded machine).
  Done 2026-12-21 12:49: pausing Postgres just before Redis is stopped, and unpausing it 1.6 s after, makes the not-yet-connected workers' first connect time out. A first attempt that paused Postgres only after the stop didn't reproduce it (12:47): every worker had already connected, within about 200 ms of the stop.
- **Time to diagnose:** about 10 minutes, from the workers' `.out.jsonl` logs (`pytest-287/reconciliation-lock0`) and `reconcile.py`.
- **Root cause (confirmed by the regression test):**
  - Case (4) waits for "a first run" by any worker before it stops Redis. The other workers have only skipped, so their first Postgres connect happens during the outage, where every worker fails open and runs.
  - A connect over the 1 s bound is a `Transient` `reconciliation_failed`, which is designed behaviour (D-114: a failed run never affects the consumer). But `_clean` asserts there are none.
  - On a loaded machine the first connect took over 1 s, twice per worker.
- **Why it wasn't caught earlier:** a local connect normally takes well under 1 s. It took a run loaded enough that a `taskkill` took 4 s.
- **Fix:** case (4) reports, without failing on them, the `reconciliation_failed` events that meet every condition below; they appear in a `firstConnectFailures` output line (`_first_connect_failures`).
  - `error_class` is `Transient`;
  - from a worker that hadn't connected: the event comes before the worker's first completed run, so it completed none before Redis stopped;
  - inside the outage window (from just before the stop to the restart), or on that worker's first run after Redis returned.

  Any other class, any failure outside that window, any failure from a worker that had already completed a run, and any drift still fail. `_clean` takes the allowed `(worker, run_id)` set, and every other case passes none. Commit `b7d3201` on `m6/t8e-bug-028-lock-case-4-connect` · PR #108.
- **Regression test:** `test_with_redis_stopped_every_worker_runs_then_spacing_returns`, case (4), with a test-only Postgres pause (`docker` SDK `pause()`, D-129). Postgres is paused just before Redis stops and unpaused 1.6 s after the stop. The pause is applied and reverted by `mutate.py` (file restored byte-identical each time).
  Red (2026-12-21 12:49): main's case (4). Workers 1 and 2 had not run before the stop and each failed once (`Transient`, `TimeoutError: `) before its first completed run; worker 0, which had run, didn't fail:
  ```
  E               AssertionError: reconciliation_failed:
  E               assert [{'run_id': 7...': None, ...}] == []
  E                 Left contains one more item: {'run_id': 7, 'error_class': 'Transient', 'error': 'TimeoutError: ', 'correlation_id': None, ...}
  tests\reconciliation\test_reconciliation_lock.py:192: AssertionError
  1 failed in 74.71s
  ```
  Green (2026-12-21 12:51): the fixed case (4), with the same pause:
  ```
  RECONCILE_LOCK redis-down windowS=5.6 perWorker(index, realAttempts, bypassed, runs)=[(0, 3, 12, 16), (1, 4, 12, 16), (2, 4, 12, 16)]
  RECONCILE_LOCK redis-down firstConnectFailures(worker, runId, error, at)=[(1, 3, 'TimeoutError: ', '2026-12-21T19:50:38.734685+00:00'), (2, 3, 'TimeoutError: ', '2026-12-21T19:50:38.883526+00:00')]
  1 passed in 47.93s
  ```
- **Decision Log impact:** none.
- **Summary (one sentence):** Case (4) failed on a designed Transient failure, the first Postgres connect timing out for a worker that hadn't connected before Redis stopped; it now reports such failures and still fails on any other.
- **Notes:**

---

### BUG-029 — ConcurrentIdempotentTransferTest misses its server-overlap floor of 3 on CI (2)

- **Found:** 2026-12-21 17:12 · M6 · Task T11 · branch `m6/t11-rules-slos-alerts`
- **Status:** fixed
- **Property / invariant touched:** P2 proof evidence (the tripwire for a serialized harness, D-067; per-test floor D-106). The correctness assertions passed.
- **Symptom:** The ledger-api job failed on the D-067 tripwire. The floor is `MIN_SERVER_ARRIVED_BEFORE_FIRST_COMPLETION = 3`; the run saw 2.
  ```
  [ERROR]   ConcurrentIdempotentTransferTest.lambda$hundredIdenticalTransfersCreateOneTransaction$0:75->round:165 [round 1: requests that arrived at the server before the first completed (was 2)]
  [ERROR] Tests run: 807, Failures: 1, Errors: 0, Skipped: 0
  ```
  The test's own report lines from the same run:
  ```
  CONCURRENCY real config processors=4 maxHeapMB=3996 hikari.maximumPoolSize=10 tomcat.maxThreads=200 tomcat.minSpareThreads=10 tomcat.keepAliveTimeout=60000 tomcat.maxKeepAliveRequests=100 rounds=1
  CONCURRENCY real warmup serverArrivedBeforeFirstCompletion=18 requests=100 arrivalSpreadMs=56 connections=77 clientSentBeforeFirst=75 peakInFlight=78
  CONCURRENCY real round=1 processors=4 serverArrivedBeforeFirstCompletion=2 requests=100 arrivalSpreadMs=59 reusedConnections=77/77 clientSentBeforeFirst=54 peakInFlight=67 transactions=1 distinctBodies=1 statuses={201=100}
  ```
- **How detected:** CI on PR #112 (M6 T11), head 720548d. Run 50930443788, attempt 1, job `ledger-api` 157221183037, failed at 2026-12-22T00:01:04Z (17:01 Phoenix). Runner image ubuntu-24.04 version 20261129.29.1; the job logs processors=4 but not the CPU model. The PR changes no ledger-api code: it touches infra/prometheus, scripts, docs and a new CI job. The settlement-worker and observability jobs in the same run passed.
- **Reproduction:**
  ```powershell
  cd services\ledger-api; .\mvnw.cmd test "-Dtest=ConcurrentIdempotentTransferTest"
  # CI: re-run job ledger-api of run 50930443788. Seen once, so far, on CI.
  ```
- **Time to diagnose:** found 2026-12-21 17:12 (entry opened); root cause confirmed 19:59, once the test's full CI history had been read (below).
- **Root cause:** a floor taken from a 65-observation minimum (6) isn't a lower bound on shared 4-CPU runners. The miss is a timing tail, not a harness or code defect: every correctness assertion held, and the client had sent 54 requests before the first completed (clientSentBeforeFirst=54), but only 2 reached the server's arrival filter before the owner's request finished. Same shape as BUG-014. The runner's CPU model is unknown: the ledger-api job didn't log it.
- **Why it wasn't caught earlier:** D-106 takes each floor from that test's CI minimum, which holds only until a run goes lower. After PR #37's calibration (last run 39493178184), 188 more observations stayed at or above the floor of 3: one met it exactly (3, run 47987938334, 2026-12-08), one reached 4 (run 45086690584), and two reached 5. This is the first below it.
- **Fix:** re-derive the floor per D-106 from the test's full retained CI history, including this observation: max(2, ⌊0.6 × min⌋). The other three tripwire tests' floors are unchanged (D-106 re-derives only the test that missed).
  - **History:** 263 observations, every retained run attempt with a server-overlap line, read per attempt (`gh run view <run> --attempt <n> --log`, BUG-013): 212 runs from run 38637012761 (2026-10-14) to run 50935080516 (2026-12-22). min 2 (this run), then 3, 4, 5, 5; median 16; max 63. On this run's image (20261129.29.1): n 62, min 2, then 3. Five attempts on 2026-10-14 ran the test before the server-arrival measurement existed and have no value. Per-attempt list: `docs/evidence/bug-029-transfer-overlap-history.txt`.
  - **Floor:** max(2, ⌊0.6 × 2⌋) = 2, recorded with n, the minimum and the runs beside the constant.
  - **Hardware:** the ledger-api job now prints its runner's CPU model before `./mvnw -B verify` (`RUNNER_CPU cpu="…" logical_cpus=N`), so a future miss names its hardware (CI-runner-hardware open issue).
  - **Commits:** `5433db4` (floor, history, CI CPU step, docs) and `bc6fefb` (this entry's fix commit) on `m6/t11b-bug-029-transfer-overlap-floor` · PR #113.
- **Regression test:** `ConcurrentIdempotentTransferTest` (`services/ledger-api/src/test/java/dev/aryanyeole/ledgerapi/`).
  - **Red before:** CI run 50930443788 attempt 1 (`720548d`, PR #112): overlap 2 < floor 3. A floor calibration can't be reproduced on demand; locally (i5-1240P, 16 logical CPUs) the round reads 100.
  - **Green after:** PR #113's CI, run 50959126668 attempt 1 on `bc6fefb`: overlap 27 ≥ the floor of 2, on `RUNNER_CPU cpu="Intel(R) Xeon(R) 6975P-C" logical_cpus=4` (the new step's first output), image 20261129.29.1. No synthetic test.
- **Decision Log impact:** none (D-106 covers re-deriving a floor after a miss).
- **Summary (one sentence):** ConcurrentIdempotentTransferTest's server overlap reached 2 on a shared 4-CPU runner against a floor of 3 taken from a 65-observation minimum of 6; the floor is re-derived per D-106 from the full history of 263 observations (min 2), and the ledger-api job now logs its runner's CPU model.
- **Notes:** Related: BUG-003 and BUG-005 (server-overlap floor misses; BUG-005's fix gave each tripwire test its own floor from its CI history, D-106: this test's is 3). In the same round, every correctness assertion passed: one transaction, one distinct body, 100 × 201.
  - The rerun on PR #112 (run 50932862312, attempt 1, head `fb66ecc`, the commit that added this entry) saw 5 for this test (`CONCURRENCY real round=1 processors=4 serverArrivedBeforeFirstCompletion=5 requests=100 arrivalSpreadMs=46 reusedConnections=100/100 clientSentBeforeFirst=35 peakInFlight=91 transactions=1 distinctBodies=1 statuses={201=100}`); the job passed.

---

### BUG-030 — slo:error_ratio:rate7d{slo="write_latency"} is negative (−0.444) after ledger-api restarts hide a counter reset

- **Found:** 2026-12-21 20:49 · M6 · Task T12 · branch `m6/t12-grafana-dashboard`
- **Status:** fixed
- **Property / invariant touched:** none of invariants 1–7. D-170's SLO series (SLO-2 write_latency), which feed the burn alerts (D-169) and the 7-day error budget.
- **Symptom:** an impossible error ratio and budget. Instant queries against the Compose stack's Prometheus (v3.13.7) at about 2026-12-22T03:50Z:
  ```
  slo:error_ratio:rate7d{slo="write_latency"}              -0.44444444444444453
  slo:error_budget_remaining:ratio7d{slo="write_latency"}  45.444444444444414
  sum(rate(http_server_requests_seconds_count{method="POST", uri=~"/v1/(deposits|transfers|payments)", status=~"2.."}[7d]))             0.000014887873800349578
  sum(rate(http_server_requests_seconds_bucket{method="POST", uri=~"/v1/(deposits|transfers|payments)", status=~"2..", le="0.25"}[7d])) 0.000023155298609995134
  ```
  The le="0.25" bucket's 7-day rate is above the count's, although a bucket never exceeds its count. All of the difference is in `uri="/v1/payments"` (count 1.488676e-5/s, bucket 2.316026e-5/s; deposits and transfers 0). Both series have 1,717 samples in the window.
- **How detected:** manual check. T12's screenshot of the new Ledger overview dashboard (`scripts\check-dashboard.ps1 -Screenshot`), panel "SLOs: error budget and burn rates", showed the write_latency 7-day budget far above 100%; the queries above confirmed it.
- **Reproduction:**
  ```powershell
  # On the Compose stack after ledger-api has been recreated more than once with observability-smoke.ps1 as the only write traffic:
  $q = 'slo:error_ratio:rate7d{slo="write_latency"}'
  (Invoke-RestMethod ("http://127.0.0.1:9090/api/v1/query?query=" + [uri]::EscapeDataString($q))).data.result
  $f = 'method="POST", uri="/v1/payments", status="201"'
  foreach ($e in "resets(http_server_requests_seconds_count{$f}[7d])", "resets(http_server_requests_seconds_bucket{$f, le=""0.25""}[7d])") {
    (Invoke-RestMethod ("http://127.0.0.1:9090/api/v1/query?query=" + [uri]::EscapeDataString($e))).data.result.value }
  ```
- **Time to diagnose:** found 20:49; the mechanism below was confirmed from the raw samples by 20:52; the design (D-185) was approved after reading Prometheus 3.13.7's, client_java 1.7.0's and Micrometer 1.17.1's source (below).
- **Root cause:** `rate()` detects a counter reset only when a sample is lower than the one before. ledger-api's counters restart at 0 when the container is recreated, and observability-smoke.ps1 posts the same 5 payments every run, so a new process can climb back to its predecessor's value before its first scrape. The transitions of the two `/v1/payments` series over the 7-day window (Unix time, count, le="0.25" bucket):
  ```
  1797889843.376 count 1 le0.25 1
  1797890708.294 count 5 le0.25 5
  1797891028.267 count 1 le0.25 1     <- restart, seen as a reset by both
  1797891188.249 count 5 le0.25 5
  1797897074.61  count 5 le0.25 4     <- restart: count 5 -> 5 (reset hidden), bucket 5 -> 4 (reset counted, +5)
  1797911279.207 count 5 le0.25 5
  ```
  `resets()` over 7d: count 1, bucket 2. The bucket gains a reset's worth of increase that the count doesn't, so `(count - bucket) / count` in the write_latency rules (`infra/prometheus/rules/slo.yml`) goes negative. The settlement_timeliness rules have the same `count - bucket` shape, and `slo_resets_test.yml` shows them going negative the same way; the 6h window the burn alerts read was seen at -100 (Notes). Nothing in the rules bounded the ratio to [0, 1]. A missed reset on the bucket alone (the mirror) overcounts bad events but stays in [0, 1], because a bucket's increase is never negative.
- **Why it wasn't caught earlier:** the promtool tests (`infra/prometheus/tests/slo_test.yml`, `slo_7d_test.yml`) feed counters that never reset; rules-check checks that rules evaluate without error, not their values.
- **Fix:** clamp the SLO outputs (D-185, amends D-170): every `slo:error_ratio:*` rule (3 SLOs x 5 windows) is `clamp(…, 0, 1)`, every `slo:burn_rate:*` is `clamp_min(…, 0)`, and `slo:error_budget_remaining:ratio7d` is `clamp_max(…, 1)` (`infra/prometheus/rules/slo.yml`). `clamp` keeps NaN (checked on v3.13.7), so 0/0 still never fires a burn alert. The clamps keep outputs possible but approximate: a hidden reset's information is gone, and `docs/observability/alerts.md` ("SLOs across restarts") states the bound (at most the requests the restarted instance served before its first scrape) and the burst-only case.
  - **The exact fix, not taken:** Prometheus 3.13.7's `created-timestamp-zero-ingestion` (experimental; `docs/feature_flags.md` at v3.13.7; the V2 head appender writes a 0 at the start timestamp) would make `rate()` see every reset. The worker exposes `_created` in OpenMetrics 1.0.0, but ledger-api negotiates protobuf, and client_java 1.7.0's `PrometheusProtobufWriterImpl` sets `created_timestamp` only for counters (lines 151–152); a live protobuf scrape had it on every counter and on 0 of 5 `http_server_requests_seconds` and 0 of 6 `ledger_db_lock_wait_seconds` metrics. Micrometer 1.17.1 passes the timestamp for histograms; the writer drops it. Open issue in PROGRESS.
  - **Commits:** `c23a3f2` (this entry, opened before the fix), `c1f7d65` (clamps, `slo_resets_test.yml`, M36–M45, alerts.md, D-185, open issue) and this entry's fix commit, on `m6/t12b-bug-030-slo-counter-resets` · PR #114.
- **Regression test:** `infra/prometheus/tests/slo_resets_test.yml`, run by CI's `observability` job: a missed count reset (count 5 -> 5, good bucket 5 -> 4) and the mirror (count 5 -> 4, bucket 3 -> 4) for SLO-2 and SLO-3, against 60 fast requests a minute on another series; every error ratio in [0, 1] and not NaN, every burn rate >= 0, every budget <= 1, no SLOFastBurn or SLOSlowBurn. Mutations M36–M45 in `scripts\rules-mutations.ps1` remove each reachable lower clamp.
  - **Red before:** main's `slo.yml` (bbd62c3; last changed in 74f5ce6) with the new test, promtool 3.13.7: the missed-count case fails, e.g. `got: {__name__="slo:error_ratio:rate1h", slo="write_latency"} -8.247422680412425E-03`, `count({__name__=~"slo:error_ratio:rate.*"} >= 0 <= 1)` got 5 (expected 15), `count({__name__=~"slo:burn_rate:rate.*"} >= 0)` got 5 (expected 15), `count(slo:error_budget_remaining:ratio7d <= 1)` got 1 (expected 3). The mirror passes on main, as the analysis predicts.
  - **Green after:** locally on `c1f7d65`, promtool 3.13.7 through the pinned image: all 6 test files SUCCESS; `scripts\rules-mutations.ps1` 46 checks, 0 failed (M36–M45 red); `scripts\rules-check.ps1` 8 checks, 0 failed, after which the live `slo:error_ratio:rate7d` was 0 and `slo:error_budget_remaining:ratio7d` 1 for all three SLOs. CI: PR #114's run 50972426592 attempt 1 on `c1f7d65`, job `observability` passed (6 test files SUCCESS, one more than main's 5).
- **Decision Log impact:** D-185 (amends D-170).
- **Summary (one sentence):** A restarted ledger-api whose counters were back at their old values by the first scrape hid their resets from rate() while the good bucket's reset was counted, so write_latency's error ratio went negative (−0.444 over 7 days, a 6 h burn rate of −100); every SLO error ratio is now clamped to [0, 1], burn rates to ≥ 0 and the budget to ≤ 1 (D-185), with the remaining approximation bounded and documented.
- **Notes:**
  - 2026-12-21 20:54: after a second check-dashboard run (which recreates ledger-api through observability-smoke.ps1, another 5 payments), a burn-alert window is affected too. Instant queries at 2026-12-22T03:54:41Z: `slo:error_ratio:rate6h{slo="write_latency"}` -1, `slo:burn_rate:rate6h{slo="write_latency"}` -99.99999999999991 (SLOSlowBurn reads the 6h window), `slo:error_budget_remaining:ratio7d{slo="write_latency"}` 56.55555555555553. The 5m, 30m and 1h write_latency series were NaN (no write traffic in those windows). `min_over_time(slo:error_ratio:rate6h{slo="settlement_timeliness"}[7d])` was 0: no negative settlement_timeliness value seen in the retained 6h series. T12's screenshot (`docs/evidence/m6-dashboard.png`, from this run) shows these values in the SLO panel.

### BUG-031 — The reconciler skips its own tick when its previous lease hasn't quite expired, so LedgerDrift can miss alerts.md's 75 s bound

- **Found:** 2026-12-22 09:41 · M6 · Task T14 · branch `m6/t14-alert-drills`
- **Status:** fixed
- **Property / invariant touched:** none of invariants 1–7. D-171's documented worst-case detection bound for LedgerDrift (and, by the same arithmetic, OldestAuthorizedPaymentAge) in `docs/observability/alerts.md`; the reconciliation lease (D-144); reconciliation freshness (D-165).
- **Symptom:** in T14's drift drill (second run), a drift of 1.00 on one account was in the database for 90 s and LedgerDrift never fired. The documented worst case is "60 + 5 + 5 + 5 = **75 s** plus one run's duration" (alerts.md, LedgerDrift row); the drill's limit was that plus the 10 s margin.
  - Injection: 2026-12-22T16:40:19.023Z (Prometheus `time()`), `UPDATE accounts SET balance = balance + 1.00` as settlement_worker on account 18. The drill stopped waiting at its +90.0 s deadline and repaired it at 16:41:49.462Z (+90.4 s).
  - The worker's reconciliation lines around it (Compose stack, one worker, `RECONCILE_INTERVAL_MS=60000`, `RECONCILE_LOCK_TTL_MS=60000`):
    ```
    2026-12-22T16:36:12.135522Z reconciliation_completed run_id 3 duration_ms 2
    2026-12-22T16:37:12.131290Z reconciliation_skipped   run_id 4 lease_ttl_ms 60000
    2026-12-22T16:38:12.134522Z reconciliation_completed run_id 5 drifted_accounts 1 duration_ms 6   <- the first drill run's drift
    2026-12-22T16:39:12.143226Z reconciliation_completed run_id 6 duration_ms 10
    2026-12-22T16:40:12.141040Z reconciliation_completed run_id 7 duration_ms 1
    2026-12-22T16:41:12.138530Z reconciliation_skipped   run_id 8 lease_ttl_ms 60000
    ```
    The tick after the injection (run 8) was skipped, so the next run was due at about 16:42:12, 113 s after the injection, after the repair.
  - The first drill run passed only by timing: injection 16:36:59.624Z, 12.5 s before the skipped tick 4; run 5 detected it and LedgerDrift's first firing sample was +76.2 s, inside 85 s.
  - Over this worker's life so far: `ledger_reconciliation_runs_total` ok 6, skipped 2, drift 1 (9 ticks, 2 skipped). `max_over_time(ledger:reconciliation_age:seconds[30m])` was 119.68 s against `ledger:reconciliation_freshness_bound:seconds` 120 (2 × max(lease TTL, interval)).
- **How detected:** drill. `scripts\drill-alert.ps1 -Scenario drift` (T14, uncommitted), second run on the wiped Compose stack (images built at 1e2d28e390f0): `FAIL LedgerDrift fired: not firing within its bound + margin`.
- **Reproduction:**
  ```powershell
  # On the Compose stack with one settlement-worker (Redis up), after a few minutes:
  docker compose logs --no-log-prefix settlement-worker | Select-String '"event": "reconciliation_(completed|skipped)"'
  (Invoke-RestMethod "http://127.0.0.1:9090/api/v1/query?query=ledger_reconciliation_runs_total").data.result | ForEach-Object { "$($_.metric.result) $($_.value[1])" }
  ```
- **Root cause:** with `RECONCILE_LOCK_TTL_MS` equal to `RECONCILE_INTERVAL_MS` (D-144's default, and Compose's 60 000), the holder's next attempt reaches Redis at about the moment its own lease expires. `run_one()` takes the lease (`SET … NX PX ttl`) and runs for a few ms; `run_forever` then sleeps one interval, so the next SET comes one interval plus the run plus loop overhead after the previous one, against a lease that lives exactly one interval on Redis's clock. Any early wake-up, or any disagreement between the worker's sleep clock and Redis's expiry clock larger than that run plus overhead, makes the holder find its own lease still held and skip the tick (run 4 arrived about 4 ms early). The gap between completed runs then doubles to two intervals, while alerts.md's LedgerDrift and OldestAuthorizedPaymentAge bounds assume one; ReconciliationStale (3 × max(TTL, interval)) and the freshness rule (2 ×) already allowed for it.
  - **Unconfirmed:** which clocks disagree. Redis expires keys on its wall clock and asyncio sleeps on the monotonic clock, which could diverge in Docker Desktop's VM, whose wall clock is synced with the host's; this wasn't measured. The fix doesn't depend on it: the margin is 250 times the 4 ms seen.
- **Why it wasn't caught earlier:** the lock proofs (`test_reconciliation_lock.py`, `test_reconcile_lease_redis.py`) run a 3 s lease against a 200 ms interval, the lease-paced setup, where skipping until the lease expires is the designed behaviour and their spacing tolerance (±300 ms) absorbs a tick either side. The unit tests use a stub lease or a fake Redis without expiry. Nothing ran the TTL = interval configuration for many ticks against a bound that assumes one run per interval until T14's drift drill.
- **Fix:** D-187 (amends D-144). While the lease is active, `RECONCILE_LOCK_TTL_MS` must be every-tick (≤ `RECONCILE_INTERVAL_MS` − 1000 ms, `LEASE_MARGIN_MS`), where the holder's next attempt always comes after its own lease expired, or lease-paced (≥ 2 × the interval), where the lease sets the pace; in between, `config_invalid` naming both values, exit 2, alongside D-144's floor. The default becomes interval × 11 // 12; Compose sets 55 000 against 60 000. alerts.md gains each range's cadence (lease-paced: TTL + interval + 15 s plus the run); the Compose bounds are unchanged.
  - **Commits:** `6c03b99` (this entry, opened before the fix), `2bb750b` (config, Compose, tests, alerts.md, design doc, D-187), `9a6f6c0` (root cause) and this entry's update.
  - **Compose check:** the worker rebuilt at `9a6f6c068e65` (`worker_started`: lease on, ttl 55000, 21:22:25Z). From its first completed run, 21:23:25.537Z, to 21:38:25.590Z: 16 completed runs in a row (run_id 2–17), 0 skipped, consecutive completions 59.997–60.010 s apart. Its run_id 1 (21:22:25.503Z) was skipped on the replaced container's lease: that container, still on TTL 60 000, last completed a run at 21:21:55.109Z (Prometheus `ledger_reconciliation_last_completed_timestamp_seconds`), so its lease lived until about 21:22:55. Another worker's live lease is a designed skip. The replaced container's own history shows one more self-skip just before: completions at 21:19:55.112Z and then 21:21:55.109Z.
- **Regression test:** `tests/unit/test_reconcile_lease.py::test_the_holder_runs_every_tick_in_the_every_tick_range[default]`: the real `run_forever` against a fake Redis whose PX expiry runs on its own clock, each tick arriving 4 ms before one interval has passed on it; with the default TTL every one of 3 ticks must run. `test_config.py::test_the_lock_ttl_is_every_tick_or_lease_paced_and_refused_between` (59000 and 120000 accepted; 59001, 60000 and 119999 refused, naming both values) and `test_a_lock_ttl_equal_to_the_interval_exits_2` (subprocess: exit 2, one `config_invalid`). `test_the_lease_sets_the_pace_in_the_lease_paced_range` keeps the designed skips at TTL = 2 × interval.
  - **Red before:** the new tests on main's `config.py` (1e2d28e): 3 failed, 2 passed. `[default]`: `AssertionError: (60000, ['reconciliation_completed', 'reconciliation_skipped', 'reconciliation_completed'])`; the range test: `Failed: DID NOT RAISE ConfigError`; the subprocess test: `assert 1 == 2`, the worker past config and stopped at `db_unavailable`. `[compose]` (an explicit 55000) and the lease-paced case pass on main, as expected.
  - **Green after:** on `2bb750b`: `pytest tests/unit` 507 passed; `test_reconcile_lease_redis.py`, `test_reconciliation_lock.py`, `test_startup_cleanup.py`, `test_reconcile_connection.py` 25 passed (the lease-paced proofs unchanged: `RECONCILE_LEASE window=2.5s completed=1 skipped=11`).
- **Decision Log impact:** D-187 (amends D-144).
- **Summary (one sentence):** With the lease TTL equal to the reconcile interval, the holder's next tick raced its own lease's expiry and sometimes skipped, doubling the gap between runs past LedgerDrift's documented bound; the TTL must now be at least 1 s below the interval or at least twice it (D-187), with Compose at 55 000.

### BUG-032 — ConcurrentIdempotentTransferTest misses its re-derived server-overlap floor of 2 on CI (1)

- **Found:** 2026-12-22 14:59 · M6 · during BUG-031's PR #117 (branch `m6/t14b-bug-031-lease-self-skip`)
- **Status:** fixed
- **Property / invariant touched:** P2 proof evidence (the D-067 tripwire for a serialized harness; per-test floor D-106, re-derived by BUG-029 to 2).
- **Symptom:** The ledger-api job failed on the D-067 tripwire: round 1 saw 1 request reach the server before the first completed, against BUG-029's floor of 2.
  ```
  [ERROR]   ConcurrentIdempotentTransferTest.lambda$hundredIdenticalTransfersCreateOneTransaction$0:78->round:168 [round 1: requests that arrived at the server before the first completed (was 1)]
  [ERROR] Tests run: 807, Failures: 1, Errors: 0, Skipped: 0
  ```
  The test's own report lines from the same run:
  ```
  CONCURRENCY real config processors=4 maxHeapMB=3926 hikari.maximumPoolSize=10 tomcat.maxThreads=200 tomcat.minSpareThreads=10 tomcat.keepAliveTimeout=60000 tomcat.maxKeepAliveRequests=100 rounds=1
  CONCURRENCY real warmup serverArrivedBeforeFirstCompletion=7 requests=100 arrivalSpreadMs=58 connections=92 clientSentBeforeFirst=52 peakInFlight=92
  CONCURRENCY real round=1 processors=4 serverArrivedBeforeFirstCompletion=1 requests=100 arrivalSpreadMs=65 reusedConnections=92/92 clientSentBeforeFirst=26 peakInFlight=28 transactions=1 distinctBodies=1 statuses={201=100}
  ```
- **How detected:** CI on PR #117, head c43f359. Run 51176848452, attempt 1, job `ledger-api` 158060990458, failed at 2026-12-22T21:43:53Z (14:43 Phoenix). Runner image ubuntu-24.04 version 20261129.29.1; `RUNNER_CPU cpu="Intel(R) Xeon(R) 6975P-C" logical_cpus=4`. The PR changes no ledger-api code: it touches the settlement-worker's config and tests, docker-compose.yml and docs. The settlement-worker and observability jobs in the same run passed.
- **Reproduction:**
  ```powershell
  cd services\ledger-api; .\mvnw.cmd test "-Dtest=ConcurrentIdempotentTransferTest"
  # CI: re-run job ledger-api of run 51176848452. Seen once, so far, at this floor.
  ```
- **Root cause:** D-106's floor, 0.6 × a test's CI minimum with a minimum of 2, isn't a lower bound on shared 4-CPU runners. How many of the 100 requests reach the server's arrival filter before the owner finishes is a timing tail, and this run sat at its bottom. It isn't a harness or code defect: every correctness assertion held. BUG-029 had already lowered this test's floor to 2, the smallest D-106 allows. An observation of 1 leaves the rule no floor: max(2, ⌊0.6 × 1⌋) is still 2, and a floor of 1 is vacuous, because the owner counts itself and a serialized harness also scores 1. Observations from this run: the round's report line shows transactions=1, distinctBodies=1 and 100 × 201; the client had sent 26 requests before the first completed (clientSentBeforeFirst=26), peak in-flight 28, but 1 reached the server's arrival filter before the owner's request finished. The warm-up round saw 7.
- **Why it wasn't caught earlier:** the transfer proof's retained CI history (n = 263, BUG-029) had a minimum of 2. Each floor holds only until a run goes lower, as BUG-005 (a floor taken from another test), BUG-014 and BUG-029 (per-test floors) showed in turn.
- **Fix:** D-188 (amends D-067 and D-106). The server overlap of the six tests that fire through `ConcurrentRequestHarness.fire` (ConcurrentIdempotentTransferTest, OppositeTransfersNoDeadlockTest, ConcurrentIdempotentPaymentTest, PaymentAuthorizeLockOrderTest, RedisOutageTest and IdempotencyFastPathTest) is report-only: printed every run, never asserted. Their `MIN_SERVER_ARRIVED_BEFORE_FIRST_COMPLETION` constants and `UNCALIBRATED_SERVER_OVERLAP_FLOOR` are removed. The gate against a serialized harness is the D-017 control `CheckThenInsertIdempotencyTest`, which uses the same `fire()` path (`fire(Supplier)` delegates to `fire(List)`) and the same server limits (the same `@SpringBootTest` properties and `ServerArrivals.Configuration`, with no Tomcat or Hikari overrides). Its D-133 barrier gives n = 1, and fails, when two requests are never in the handler at once. The open issue on deterministic overlap (D-141's hook plus `pg_blocking_pids`) now covers all four proofs.
  - **Commits:** `a0f9370` (this entry, opened before the fix; cherry-picked from `40129e9` on `m6/t14b-bug-031-lease-self-skip`), `4ef5dd8` (the six tests, the harness, the control's comments, `scripts\serialized-harness-check.ps1`, D-188, the open issue, the interview gate) and this entry's update.
- **Regression test:** `scripts\serialized-harness-check.ps1` (D-183). It works on a temporary copy of `services\ledger-api` (with `infra\postgres\init`), and the working tree is never written. It is not in CI: in CI the control itself is the gate.
  - **Red before:** run #271 above: `requests that arrived at the server before the first completed (was 1)` against a floor of 2.
  - **Green after** (`4ef5dd8`, local i5-1240P, processors=16): 22 checks, 0 failed.
    - **baseline:** every selected test passes.
    - **serialized** (`return send(httpRequest);` inside `synchronized (ConcurrentRequestHarness.class)`): the control's round fails with `[round 1: harness produced no overlap (new TRANSFER transactions = 1)]` (`CONCURRENCY control round=1 … serverArrivedBeforeFirstCompletion=1 … transactions=1 distinctBodies=2`). BUG-013's regression test, which doesn't go through `fire()`, passes. The six proofs pass and each prints overlap 1.
    - **latch-1** (`new CountDownLatch(2)` → `(1)`): BUG-013's regression test fails, `expected: 2 but was: 1` (`transactions=1`).
    - **Full ledger-api suite** on `4ef5dd8`: `Tests run: 807, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS.
- **Decision Log impact:** D-188 (amends D-067 and D-106).
- **Summary (one sentence):** ConcurrentIdempotentTransferTest saw 1 request at the server before the first completed on CI, below a floor D-106 can't lower without making it vacuous; the six harness proofs' server overlap is now report-only, and the D-133 control, which fails whenever the harness is serialized, is the gate (D-188).
