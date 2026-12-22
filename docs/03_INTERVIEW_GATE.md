# Ledger Service — Interview Gate

> A milestone is done when its questions can be answered **cold, out loud, in under a minute each**. The "must mention" column is the grading rubric, not a script — answers should come from having built it.

---

## M1 — Schema and the invariant

| Question | A complete answer must mention |
|---|---|
| Why enforce the double-entry invariant in the database instead of the service? | Two writers in two languages; a constraint can't drift; app check is a promise, constraint is a guarantee; also protects against manual SQL/bugs |
| Why is the trigger `DEFERRABLE INITIALLY DEFERRED`? | Entries are inserted one row at a time; mid-transaction the sum is temporarily non-zero; checked once at COMMIT |
| A row-level `CHECK` can't do this. Why? | CHECK sees one row; invariant spans rows |
| What can still bypass the trigger? | Superuser (`session_replication_role = replica`, `DISABLE TRIGGER`); owner (drop/disable triggers, regrant itself) → runtime roles own nothing (D-033); TRUNCATE now blocked by a statement trigger (D-041); search_path/temp-table shadowing closed by qualified names + pinned search_path + no TEMP (D-040); a balanced pair appended to an old transaction passes the sum check — enforced by code/grants, not the trigger |
| Why are entries append-only? How do you fix a wrong posting? | Audit trail; corrections are new reversing transactions, never edits |
| Why `NUMERIC` and not `double`? Show what breaks. | Binary floating point can't represent 0.1 exactly; `0.1 + 0.2 ≠ 0.3`; rounding drift compounds across millions of entries; explicit scale and rounding mode |
| Why three DB roles and not two? | An owner can disable/drop triggers and grant itself TRUNCATE; Flyway-only owner, runtime roles own nothing; proven by DbRolePrivilegesTest |
| If the database enforces the invariant, why reconcile? | Trigger guarantees no commit introduces imbalance, not that the ledger is balanced; drift committed around it (superuser) can be silently offset by a later matching commit; materialized balances aren't checked by the trigger at all |
| Why a statement-level trigger for append-only? | Row triggers miss zero-row statements and never see TRUNCATE; one trigger, one firing per statement; 23001 distinguishes it from grants (42501) and balance (23514) — DELETE on transactions failing with 23503 at v2 shows why exact SQLState matters |

## M2 — API, idempotency, concurrency

| Question | A complete answer must mention |
|---|---|
| Walk me through `POST /transfers` from request to commit. | Key insert → conflict handling → lock accounts in id order → funds check → transaction + entries + balances → store response → commit → deferred trigger fires |
| 100 identical requests arrive at once. What happens, step by step, at the database? | First INSERT wins the unique index; others block on the uncommitted index entry; owner commits; waiters see conflict, read committed row, replay stored response; one transaction total |
| Same key, different body — why 422 and not 409? | IETF Idempotency-Key draft: 422 = key reused with different payload (client bug); 409 = original still in progress (retry later) |
| Why fingerprint the request at all? | Without it a client bug that reuses a key silently returns the wrong result for a different operation |
| How do you canonicalize the body for the hash? | Hash the parsed/normalized DTO (sorted keys, normalized decimals), not raw bytes — whitespace or key order would change the hash |
| Why sort account locks by id? What happens if you don't? | A→B and B→A concurrently take locks in opposite order → deadlock; Postgres detects and kills one; ordering removes the cycle |
| Insufficient funds — is that response idempotent too? | Yes; stored against the key; replay returns the same 422 even if funds arrive later |
| Why keyset pagination for `/transactions`? When is offset fine? | Offset scans and discards N rows (degrades with depth, unstable under inserts); keyset uses the index; offset is fine for small tables / jump-to-page UIs |
| Why does a lock timeout sometimes return 409 and sometimes 503? | 55P03 on the key insert = a duplicate still in flight (409, retry with the same key); on the account locks = contention (503 + Retry-After); translated where raised, neither stored, both roll back (D-050) |
| What guarantees an idempotency key never commits without its response? | Key, effect and response in one transaction; stored outcomes roll back to a savepoint taken after the key claim (D-064); a deferred constraint trigger re-reads the row at COMMIT and raises 23502 if the response is missing (D-059); once completed, the row can't change: V16's BEFORE UPDATE trigger refuses any change to client_id, key, request_hash, status_code or the response_body text (23514 idempotency_keys_immutable, D-140) |
| How do you know the concurrency test isn't passing by luck? | The check-then-insert negative control on the same harness lets duplicates through every round, and its barrier fails a serialized harness (n = 1); it runs in every CI run of the suite and is the gate, so the proofs' server overlap is printed, not asserted (`scripts\serialized-harness-check.ps1` shows the control red and the proofs green when the harness is serialized); red mutation goes red; the overlap figure comes from the local soak with hardware stated (D-067, D-133, D-188, BUG-003) |
| What exactly is "byte-identical"? | Response bodies, per key: the owner stores JSONB and returns response_body::text, replays return the same text; headers differ (correlation id); different keys may format the same content differently (D-044) |
| If the database rejects overdrafts, why check funds in Java? | Without it the no_overdraft CHECK fires as 23514 → an unstored 500, so a retry gets another 500; the Java check produces a stored, idempotent 422; the constraint is the backstop |
| What's the known gap in your keyset pagination? | created_at is the posting transaction's start time, so a late commit behind a passed cursor is never seen by that traversal; ordering by id has the same gap; pinned by a characterization test; M7's stream must handle it (D-053) |

## M3 — Outbox and exactly-once effects

| Question | A complete answer must mention |
|---|---|
| Why not publish to Kafka inside the request? | Dual-write problem: DB commit and Kafka send can't be atomic; either can succeed alone |
| How does the outbox fix it? | Event row written in the same DB transaction as the state change; separate relay publishes; event exists iff state change committed |
| What does "exactly-once" mean in your system? | Exactly-once **effects**, not delivery; delivery is at-least-once; dedup row in the same DB transaction as the effect |
| Worker crashes after the DB commit but before the offset commit. What happens? | Redelivery → `processed_messages` insert conflicts → skip → commit offset; no double effect |
| Worker crashes after calling the processor but before the DB commit? | Redelivery → processor called again with same idempotency key (payment id) → same decision → effect applied once |
| Why poll by `published_at IS NULL` instead of tracking the last published id? | Identity ids can commit out of order; a high-water mark skips late commits |
| How is per-payment ordering preserved? | Kafka key = payment id → same partition → ordered within partition; ordering only needs records within a partition processed one at a time. The current worker processes everything one at a time (one loop across all partitions), which is stricter than ordering needs and is where its throughput limit comes from (T15 §4.7) |
| Why must authorize lock accounts before inserting the payment? | FK takes KEY SHARE on customer and merchant; cycle with a settle holding ESCROW; two authorizes deadlock upgrading KEY SHARE; locking only {customer, ESCROW} cycles with a transfer when merchant id < customer id; one ascending FOR UPDATE before any account-locking statement (D-075) |
| Why does the relay mark rows only after every ack? What does a crash after the acks do? | At-least-once seam; byte-identical republish; consumer dedup; marking before acks loses records (MockProducer case) |
| Kafka was paused. Did the outbox lose anything, and how did you prove it? | Nothing marked during the outage; a paused broker's kernel still accepts requests, so timeouts later appear as duplicates; pause can't show loss, the MockProducer case shows the loss mechanism |
| Two relays run at once. What ordering do you keep? | FOR UPDATE SKIP LOCKED gives disjoint batches; per-key order isn't kept; causal order of first copies is; stale redeliveries are absorbed by per-event dedup (D-100) |
| Why ON CONFLICT (consumer_group, event_id) and not a bare ON CONFLICT? | A target needs SELECT on its columns; untargeted DO NOTHING treats any unique violation as "processed" → silent loss; targeted fails loudly (D-078) |
| How do you know dedup, not the status guard, caught the redelivery in the crash test? | Separate log events per layer; the mutation that ignores the dedup row count passes the ledger checks and fails only the layer assertion |
| What did your negative control show? | Effect then mark; 20 of 20 double-applied; every posting balanced so the P1 trigger stayed silent; only ESCROW = Σ AUTHORIZED saw it → the M4 reconciliation check |
| Why didn't per-leg locking in leg order deadlock, and why sort anyway? | ESCROW has the lowest id and everyone takes it first — that's luck from seeding order, not a protocol; it also held locks far longer (8.4 s) |
| Why clock_timestamp() for published_at? | now() is the relay transaction's start, before its sends and acks |
| Why does the worker fail on an event for an unknown payment instead of skipping it? | Outbox row and payment commit together, so it can't happen normally; committing the dedup row would hide corruption forever |

## M4 — Settlement and reconciliation

| Question | A complete answer must mention |
|---|---|
| What does reconciliation check and why does a real ledger need it? | Per account: materialized balance vs `SUM(entries)`; global `SUM(entries) = 0`; ESCROW's entry sum = Σ AUTHORIZED payment amounts. The trigger guarantees each commit balances, not that balances match entries or that a balanced posting should exist; catches bugs in either writer, manual edits, partial deploys |
| Why does reconciliation have to read one snapshot? What did your proof and control show? | Two reads under READ COMMITTED see different commits → false drift; one statement = one snapshot (D-019, D-114). Soak: 0 drifted of 2,000 runs, a write in flight at every snapshot; split-snapshot mutation 170/200 drifted; two-query control drifts exactly {A:+x, B:−x} at a barrier, REPEATABLE READ clean; 2,685/10,000 under load (local, i5-1240P) |
| How do you know the snapshot proof isn't passing because nothing was happening? | In-flight tripwire: a transaction with id > the run's max_transaction_id and created_at < as_of started before the snapshot and wasn't in it; floor 11 of 20 calibrated on CI (D-106, D-134); load-disabled run goes red |
| What does the ESCROW = Σ AUTHORIZED check catch that the others can't? | A balanced posting that shouldn't exist (double settle, M3's negative control) and a status change without a posting (drift case D); every per-account and global check stays 0 |
| Drift alert fires at 3 AM. How do you find the cause? | Which accounts and which check; the window last_clean_as_of → first_drift_as_of; transactions in that window by kind and correlation_id → logs; last_entry_id; a balance written without an entry leaves no entry, only the window; which service/version (M6) |
| How do you split a $100 payment with a 2.9% fee without losing a cent? | Fee rounded explicitly (HALF_EVEN, once, in Java at authorize, D-074); merchant = amount − fee, never computed independently |
| What's a poison message and what do you do with it? | A message that fails because of what it contains, every time. Classify first (D-107): classified poison → DLQ on the first failure; unclassified → bounded retries (5) → DLQ; transient → retry indefinitely with backoff, never DLQ; fatal → stop the worker. DLQ keeps original bytes, no dedup row, replayable (D-111, D-125); never block the partition forever |
| Why not dead-letter a DB outage? | It isn't the message's fault: an outage would drain the whole topic into the DLQ and force a mass replay; a revoked grant would do the same. Transient failures retry in place and show up as lag |
| Why does a retry re-run the processor call, and why is that safe? | Retry = redelivery to self (D-108): the same path a Kafka redelivery takes; the processor is idempotent by payment id (D-010), so it returns the decision already made; dedup and the status guard cover the effect |
| The processor timed out. Approve, decline or retry? | Retry. A timeout is "unknown": the processor may have decided and the reply was lost. Mapping it to decline would release escrow for money that was captured. Unavailable = never reached the processor; timeout = may have decided (D-112) |
| Why pause the partition instead of sleeping in the handler? | Sleeping stops polling → max.poll.interval eviction and a rebalance (measured: rejoined after ~2.1 s with a 2 s limit), and blocks every partition; pausing keeps heartbeating and lets other partitions move |
| Why must a paused partition's already-fetched records be dropped? | A committed offset is a position, not a per-message ack; committing a later record's offset acknowledges the failed one, so it's silently skipped (the mutation committed offset 2 past P at 0) |
| The DB connection died during COMMIT. What happened to the settlement? | Unknown outcome; the connection is terminated, the record retried after reconnecting (role re-checked); if the commit landed, dedup skips the effect; if not, it applies once (D-109) |
| A payment.authorized was dead-lettered. Where's the customer's money and how do you recover it? | Still in ESCROW, payment AUTHORIZED; reconciliation stays clean; replay re-produces the original key/value/headers (no dlq.*) — no dedup row exists, so it settles once; a second replay is skipped (D-125) |
| An idempotency key expired 3 hours ago. The same request arrives. What happens? | It replays until the purge deletes it; after the purge the key is new (a second effect). The DB refuses deleting a live key (23514 idempotency_keys_purge, D-119); a request blocks on an in-flight purge and becomes owner or replays depending on commit/rollback |
| When can you delete a processed_messages row? | Only once its message can no longer be delivered: older than the longest retention of any topic the group reads plus any offset-reset look-back (offsets.retention.minutes) plus a margin; otherwise an offset reset readmits it (D-121) |
| A test was deleted and the suite stayed green. How would you catch it? | A deleted test can't fail and counts rose anyway (PR #47); diff test sources against main with rename detection off, per PR; audit across PRs per commit, since a range diff hides add-then-delete (D-130) |
| Why does ledger-api set a login timeout in a driver config file? | Flyway uses a plain driver DataSource that takes no Hikari settings, and pgjdbc ignores DriverManager's login timeout, so a DB that accepts TCP but never answers hung startup forever (BUG-012, reproduced with a paused Postgres and a thread dump); the classpath file reaches every connection and survives a replaced URL (D-132) |

## M5 — Redis

| Question | A complete answer must mention |
|---|---|
| Redis loses all data. What breaks? | Nothing correctness-wise — Postgres unique key is the guarantee; only latency rises |
| How do you invalidate the balance cache, and when can a client read a stale balance? | Invalidate after DB commit; window between commit and invalidate (or failed invalidate) → TTL bounds staleness; why that's acceptable for reads but never used for funds checks |
| Why a distributed lock for reconciliation, and what if the lock holder dies? | It saves scans, not correctness: each run is one read-only snapshot, so a double run is harmless (D-114, D-115). `SET NX PX` lease, never released; a dead holder's lease expires after its PX and the next tick on any instance takes it. The guarantee: at most one lease-holding run per lease period while Redis answers within the bound; fails open (Redis down or stalled → every instance runs, harmless). No fencing token because nothing is written; if reconciliation ever writes, a token from a Postgres sequence and a conditional write in the same transaction (design doc §7) |
| Walk me through the populate race. Why does the balance cache need a token? | Reader misses, reads the old balance from the DB; a writer commits and deletes the key; the reader then writes the old value, which nothing will delete before the TTL. Token key `bal-gen:{id}`: one `MGET` of value and token, then a Lua compare-and-set writes only if the token is unchanged (absent included); each invalidation deletes the value and changes the token. The reader's `MGET` precedes its DB snapshot, so any commit it didn't see invalidates after the `MGET`: the CAS fails or the invalidation deletes what it wrote. Residuals (evicted token, a JVM or Redis pause longer than the 300 s token PX) are bounded by the 60 s value TTL (D-142, design doc §4) |
| Why invalidate after the commit, and after the connection is released rather than in `afterCommit`? | Before the commit, a reader can repopulate the old value between the delete and the commit; inside the transaction, it's a network call holding locks (invariant 5). Spring's `afterCommit` runs before the connection goes back to the pool, so a Redis call there holds a pooled connection for up to the command timeout on every posting, and a paused Redis would shrink the pool. `WriteTransactions` runs post-commit actions after `TransactionTemplate.execute` returns, only on `STATUS_COMMITTED`; `RedisGateway` throws if a transaction is active (D-147, D-149). The worker invalidates after its settle transaction block exits |
| A Redis command timed out. Did it run? | Maybe: a paused server's kernel accepts the bytes and executes them on resume (the D-099 broker lesson), and closing the connection doesn't help. So every command must be safe to execute late: the populate is a token CAS; `SET NX` with a relative PX that starts at execution, sized with a 1 h margin; an invalidation is a delete; a late lease costs one skipped period (design doc §1.5, §5 rows 2a–2e) |
| Why can't the idempotency fast path decide a 422? | Redis may only replay a completed stored response whose fingerprint matches (D-135, D-139). An absent, evicted or old entry proves nothing about the key, so a mismatch, a key in flight (409) or "is this key new?" goes to the DB, which alone answers 422. Unstored outcomes (D-045) never exist in `idempotency_keys`, so they never reach Redis |
| Can a purged idempotency key replay from Redis? | No, by construction: an entry is written only if the row's `expires_at − clock_timestamp()` (measured by the DB) exceeds TTL (10 min) + margin (1 h), and its PX starts when Redis executes the `SET`, so it expires at least one margin before the row can be purged (D-020, D-119, D-139). Residual: a `SET` delayed more than 1 h before executing. A Postgres reset or restore without a Redis flush is the other way to replay a missing row, hence the runbook flush (design doc §9.1) |
| The worker crashed after committing a settle and before invalidating. What invalidates the balances? | Redelivery → the dedup row exists → `duplicate_skipped`, which still invalidates: the account ids come from the event plus system ids read at startup, no payment row needed. Stale until the redelivery is processed, bounded by the TTL. Proven with `FAULT_POINT=AFTER_DB_BEFORE_INVALIDATION` in `test_balance_invalidation.py` (D-148). ledger-api has no redelivery, so its crash window is a TTL-bounded residual |
| Why a Redis lease for reconciliation and not a Postgres advisory lock? | `pg_try_advisory_xact_lock` is released when the ~100 ms run commits, so it stops overlap but not N scans per interval; a session advisory lock ties leadership to one connection with no TTL, and the reconciler drops and reopens its connection on failure (D-114); a lease table needs writes from a READ ONLY job. `SET NX PX` is a lease with an expiry in one command. Honest answer: without Redis already in the stack, the session advisory lock would be the right choice (D-144) |
| What did the cache benchmark measure, and how do you know its stale counter works? | Modes A (invalidate-on-commit, TTL 60 s), B (TTL-only, TTL 1 s) and C (A with Redis stopped, then paused), 3 runs each, same seed. Each k6 VU is the only writer of its accounts and tracks expected balances as BigInt; a judged read is stale if it differs, classified by `X-Cache`. Stale misses and bypasses must be 0 (they're DB reads); B is the positive control (1,562 stale reads). A served 0 stale reads of 6,014 judged reads. A run is valid only with no evictions, every judged read complete, and the mode running as configured. Test-load data with hardware stated (D-146, T15) |
| Which Redis client defaults did you change, and why? | Lettuce: 60 s command timeout → 100 ms; queuing while disconnected → `REJECT_COMMANDS`; a 30 s reconnect-delay cap → 1 s (measured 14 s of bypass after a 20 s outage with the default, about 1 s capped, D-153); a lazy connect, because connecting throws while Redis is down; one connection, no pool and no `MULTI`, to keep send order. redis-py: retries explicitly 0. Connect timeout 200 ms. spring-boot-starter-data-redis rejected: its health contributor goes DOWN when Redis does (D-136, D-137) |
| Redis is paused. Why do the API and the worker behave differently? | The API sends everything on one Lettuce connection that stays open: queued commands execute in order on resume, so its invalidations land late and read-your-writes holds (T10, design doc §5 row 2b). The worker uses a redis-py pool: a timed-out connection is dropped and every new one hangs in its `HELLO` handshake, so at most one worker invalidation executes on resume and the rest are lost; those balances stay stale up to the TTL (T11 (b2), row 2c) |
| Why did invalidation lower the hit rate? | Every posting deletes the cached values of the accounts it touches, so the next read of each misses (4,599–5,635 misses per run in A against 3,869–3,974 in B). TTL-only serves a value for its whole TTL, stale or not, and B's hits include its 1,562 stale reads. A ~57% vs B ~69%: freshness costs about 11 points at this mix (reads : writes ≈ 3 : 1). A hit rate is meaningless without the read:write mix (T15) |
| Why did a Redis outage slow settlement, and what does the worker's serial loop have to do with it? | One consumer loop processes one record at a time across all partitions and awaits the post-commit invalidation before committing the offset. Each failing invalidation was waited out in full: ~210 ms stopped (connect timeout), ~110 ms paused (command timeout), 61–69% of the outage. Completions fell to 3.8–3.9/s and 6.1–6.4/s against 12.5–14.3 authorizes/s; with no headroom even with Redis up, the backlog never drained (settle wait p50 ×3 / ×2). The waits buy nothing (a stopped Redis comes back empty; a paused one loses them). Fix: concurrent per-partition processing; a worker-side bypass trades it for staleness (M8 decision) (T15 §4.7) |
| Tell me about a concurrency test that had its own concurrency bug. | BUG-015: BUG-013's regression test counted one server arrival, not two, on main. The arrival recorder wrote each record after the response could reach the client, so a reader running right after the last response could miss one. Fixed in the readers: wait for exactly the number of requests sent, bounded, and print it. The instrument has its own happens-before; this was a defect in shared test code on main, so it went in the bug log (D-131) |

## M6 — Observability

| Question | A complete answer must mention |
|---|---|
| What are your three SLOs and their error budgets? | Name each SLI, target, window, and what burns the budget |
| What's consumer lag and what does rising lag tell you? | Latest offset − committed offset; worker slower than producers, or stuck/crashed |
| How do you trace one payment across all three services? | Correlation id: HTTP header → MDC → outbox headers → Kafka headers → Python contextvars → logs |
| Why histograms instead of averages? | Averages hide tail latency; p95/p99 are what users feel |

## M8 — Load and chaos

| Question | A complete answer must mention |
|---|---|
| Your p50/p95/p99 at 1x and 10x? What got worse first? | The measured numbers, from memory |
| Tell me about an incident you've handled. | The postmortem: timeline, detection, diagnosis time, root cause, fix, follow-ups |
| What happens when the DB connection pool exhausts — at the client, the pool, the DB? | Client latency spike then timeouts/5xx; pool queues borrowers until `connectionTimeout` → exception; DB sees fewer active connections than requests |
| Kafka goes down for 10 minutes. What do users see? | Transfers keep working (sync); payments authorize (outbox fills); settlement pauses; backlog drains on recovery, no loss |

## M9 — Design and scale

| Question | A complete answer must mention |
|---|---|
| Whiteboard the write path in 5 minutes. | — |
| Name three things that break at 100x. | Measured, not guessed — e.g. hot rows (escrow/fee accounts), outbox poller throughput, single Postgres write node — and the fix for each. For settlement, concurrent per-partition processing is the first lever: it keeps per-payment ordering, and T15 §4.7 is the measurement behind it (one serial worker fell behind authorizes even with Redis up) |
| What would you do differently? | Honest, specific |

---

## Numbers to know from memory (fill in as they're measured)

| Metric | Value | Where it's proven |
|---|---|---|
| Concurrency test: requests / transactions created / distinct response bodies | 100 / 1 / 1 (local soak 20/20, i5-1240P; CI 15/15, 4-processor runners) | `ConcurrentIdempotentTransferTest` |
| Crash recovery: iterations / duplicates / lost | 200 (100 per fault point, local soak, i5-1240P) / 0 / 0; CI 5 per point | `test_crash_recovery.py` |
| Negative control (separate-tx dedup): double-applied | 20 of 20 (local, i5-1240P); 3 of 3 on CI | `tests/negative_controls/test_separate_tx_dedup.py` |
| Cross-operation lock order: rounds / deadlocks | 20 rounds × 70 requests / 0 deadlocks (local, i5-1240P) | `test_cross_operation_lock_order.py` |
| Server overlap per test on CI | Report-only since D-188: the transfer proof reached 1 (run #271, BUG-032), which a floor can't tell from a serialized harness; the gate is the control's n > 1 | D-188 (amends D-106) |
| Reconciliation under load: runs / false drift / write in flight at the snapshot | 2,000 / 0 / 2,000 (local soak, i5-1240P); 20 / 0 / 19 CI | `test_reconciliation_snapshot.py` |
| Split-snapshot mutation: runs drifted | 170 / 200 (local) | ″ (D-051 mutation) |
| Two-query control under load: runs drifted | 2,685 / 10,000 (local); barrier → exactly {A:+7.25, B:−7.25} every run | `test_two_query_reconciliation.py` |
| In-flight tripwire floor | 11 of 20 (CI min 19 over 14 observations) | D-134 |
| Settlement under ESCROW contention (test-load, not M8) | ~22–25/s idle vs 3–7/s at ~30 authorizes/s, one worker | PR #61 |
| Balance cache: invalidate-on-commit vs TTL-only (test-load) | A (TTL 60 s): 0 stale of 6,014 judged reads, hit rate 56.9–57.8%; B (TTL 1 s): 1,562 stale of 6,538, 67.9–69.7%; freshness ≈ 11 points at reads : writes ≈ 3 : 1 | `m5-cache-benchmark.md` (T15) |
| Redis down (test-load) | Whole-run HTTP p95 within A's range in both modes and p50 within it when paused; stopped p50 up to 0.06 ms above A's highest (5.93 vs 5.87 ms). No added latency visible at whole-run granularity; outage-window latency wasn't recorded. Settles 3.8–3.9/s stopped, 6.1–6.4/s paused vs 12.5–14.3 authorizes/s (outage segments); 0 stale reads; recovery 1.0–1.3 s | `m5-cache-benchmark.md` §4.7 |
| Serial worker vs authorizes, Redis up (test-load) | 11.03–13.63 settles/s vs 11.95–14.47 authorizes/s (A and B runs); backlog 97–182 after 180 s | ″ |
| Reconnect after a 20 s Redis outage | 1,023 ms with the 1 s cap vs 13,964 ms with Lettuce's default delay | `RedisOutageTest` (D-153) |
| Fast path: rounds with all 100 wave-2 requests from Redis | 20/20 idle, 14/20 and 15/20 loaded (local); report-only on CI | `IdempotencyFastPathTest` (D-150) |
| Reconciliation lease | Gaps between lease-holding runs min 2,997 / median 3,048 / max 3,172 ms (3 s lease, 3 workers, 0 fail-open); dead-holder takeover min 72 / median 166 / max 264 ms over 3 runs | `test_reconciliation_lock.py` |
| Transfer p50 / p95 / p99 @ 1x | | `docs/load-tests/report.md` |
| Transfer p50 / p95 / p99 @ 10x | | ″ |
| 1x definition (req/s) | | ″ |
| Authorize → settled p95 | | Grafana |
| Idempotency cache hit rate under replay load | | Grafana |
| Chaos #1 time to detect / diagnose / recover | | postmortem |
| Chaos #2 ″ | | ″ |
| Chaos #3 ″ | | ″ |
| Ledger drift during all chaos runs | 0 (target) | reconciliation gauge |
