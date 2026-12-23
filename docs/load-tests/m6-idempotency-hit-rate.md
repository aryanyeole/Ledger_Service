# M6 idempotency fast-path hit rate under replay load

How often a replayed idempotency key is answered from Redis, under a stated mix of fresh keys and replays (D-174;
method in [docs/observability/measurements.md](../observability/measurements.md#idempotency-cache-hit-rate-under-replay-load)).

Every number here is test-load data from one Windows laptop: not M8's figures, and not a capacity claim. Numbers leave
this report only through the Measured-numbers row (D-015).

Evidence: [`docs/load-tests/raw/m6/`](raw/m6/), one folder per run (`run-<n>/`). Each folder holds `k6-summary.json`,
`prom.json` (the bracketing scrapes, the exact differences and both templates' raw results), `validity.json`,
`env.json` and `redis-info-{before,after}.txt`. k6's output and the seed run's account ids aren't committed
(`.gitignore`).

## 1. Setup

| | |
|---|---|
| Run | 2026-12-22 18:05–18:16 America/Phoenix, one invocation, 3 runs in sequence |
| Harness commit | `9c69673` (branch `m6/t15-idempotency-hit-rate`; from every run's `env.json` and ledger-api's `ledger_build_info`) |
| Command | `.\scripts\bench-idempotency.ps1` (defaults: `-Runs 3 -Vus 8 -DurationSeconds 180 -ReplayPercent 50 -Seed 42`) |
| Hardware (D-024) | 12th Gen Intel Core i5-1240P, 16 logical CPUs, 15.7 GB RAM |
| OS | Microsoft Windows 11 Home Single Language 10.0.26300 |
| Docker Desktop | engine 29.7.2; 16 CPUs and 8,164,073,472 bytes (7.6 GiB) of memory for its VM |
| k6 | `k6 v2.3.0 (commit/e088784614, go1.27.1, linux/amd64)`, image `grafana/k6:2.3.0` (D-146), on the Compose network `ledger-service_default`, addressing `http://ledger-api:8080` |
| Host load at t_start | free memory 2.9 / 2.6 / 3.5 GB, CPU 13% / 7% / 16% (runs 1 / 2 / 3; Chrome closed before the runs) |
| Stack | the whole Compose stack (D-167), wiped (`docker compose down -v`) and built from a clean tree at `9c69673` by `scripts\compose-build.ps1` |
| Workload | 8 VUs × 180 s per run, seed 42. Each VU owns two CUSTOMER accounts (16 per run), each funded with 1,000,000.00, and is their only writer. Every request is `POST /v1/transfers` between the VU's own two accounts, so no row is shared between VUs. |
| Mix | Per iteration, from the VU's seeded generator: with probability 50%, once the VU has a completed key, a replay of one of its own completed keys (picked uniformly) with the identical body; otherwise a transfer with a fresh key (1–999 minor units, alternating direction). |
| Before each run | A new API key (only its SHA-256 reaches Compose); ledger-api recreated with it, healthy and scraped once as the new process; warm-up of its Redis gateway (§2); the seed run (k6 `MODE=seed`: the accounts and their keyed deposits); 10 s idle. Then t_start = Prometheus `time()`, the measured k6 run, t_end = `time()` when k6 exits. |

## 2. Environment

- **No measured request crosses Docker Desktop's port forwarding.** k6 runs on the Compose network and reaches
  ledger-api by its container address. Only the runner's control calls cross it: the warm-up reads, the Prometheus
  queries and `docker` commands. That forwarding stalled about 1% of new connections in M5's first set (PR #87).
- **Warm-up:** the runner read PLATFORM_FEES's balance until `X-Cache` was `hit` or `miss` (bench-cache's BUG-017
  method). It took 1 read (476 ms) in run 1, 5 reads (1,821 ms) in run 2 and 1 read (591 ms) in run 3. Run 2's
  longer warm-up matches the load-sensitivity open issue (the API's first Redis connect after a start sometimes
  fails). Its container was replaced by run 3's recreate, so its log wasn't kept and the cause isn't confirmed. The
  seed run and the measured phase came after the warm-up in every run.
- **Redis** was up for the whole of every run. `evicted_keys` stayed 0 → 0 (`maxmemory` 256 MB, `allkeys-lru`).

## 3. Validity: 3 of 3 valid and publishable

Every run met all of the following:
- k6 exited 0. So every request returned its expected status (201), every replay matched its original's status,
  body, Content-Type and Location (`replay_differs` 0 in each of the four comparisons), and no request went without
  a response;
- mismatch 0 and unparseable 0, as exact differences;
- no ledger-api restart inside the phase: `process_start_time_seconds{job="ledger-api"}` had one value across the
  bracketing scrapes and every scrape between them;
- exact and template hits within 2%.

No run was flagged. Bypass was 0 in every run (D-150), and `evicted_keys` didn't change.

| Run | Valid | Publishable | Bracketing scrapes (UTC) | Phase (t_start → t_end, UTC) | W |
|---|---|---|---|---|---|
| run-1 | yes | yes | 01:05:42.947 → 01:08:52.931 | 01:05:47.194 → 01:08:48.161 | 181 s |
| run-2 | yes | yes | 01:09:17.929 → 01:12:22.900 | 01:09:21.215 → 01:12:22.339 | 181 s |
| run-3 | yes | yes | 01:12:52.908 → 01:16:02.884 | 01:12:57.451 → 01:15:58.566 | 181 s |

## 4. Results

Definitions:
- **Hit rate** = hits ÷ replays sent (D-174). A fresh key can't hit, so only replays are in the denominator.
- **Hits, miss, bypass, mismatch, unparseable:** exact differences of `ledger_idempotency_cache_read_total{result}`
  between the last scrape before t_start and the first after t_end (measurements.md, "Exact differences"). Counts,
  not rates.
- **Replays sent, fresh keys sent:** k6's counters `replays_sent` and `fresh_keys_sent`, from `k6-summary.json`.
- **Request rate:** k6's `http_reqs` rate over the measured run.

### 4.1 Per run

| Run | Hit rate | Hits | Replays sent | Fresh keys sent | Miss | Bypass | Mismatch | Unparseable | Replay share | VUs | Duration | Requests | Request rate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| run-1 | 100.00% | 72,414 | 72,414 | 72,601 | 72,601 | 0 | 0 | 0 | 50% | 8 | 180 s | 145,015 | 805.65/s |
| run-2 | 100.00% | 71,601 | 71,601 | 71,861 | 71,861 | 0 | 0 | 0 | 50% | 8 | 180 s | 143,462 | 797.07/s |
| run-3 | 100.00% | 77,985 | 77,985 | 78,057 | 78,057 | 0 | 0 | 0 | 50% | 8 | 180 s | 156,042 | 866.96/s |

- **Every replay was a hit, and every miss was a fresh key.** In each run, misses equal fresh keys sent and hits
  equal replays sent.
- **Cross-check:** the exact reads over all five results equal k6's requests in every run (145,015, 143,462,
  156,042). Every measured request read the cache once, and no other keyed request was in the window.
- **Replay share sent:** 49.94%, 49.91% and 49.98% of requests per run, against the 50% parameter. Each VU's first
  request is always fresh.

### 4.2 Exact differences and the template

measurements.md's templates, run as one instant query at t_end with W = 181 s, beside the published exact figures.
Neither query returned an info or a warning.

| Run | Hits, exact | `idempotency_hits` | Gap | Miss, exact | `idempotency_other_results` miss | Bypass / mismatch / unparseable (template) |
|---|---|---|---|---|---|---|
| run-1 | 72,414 | 72,506.5 | 0.13% | 72,601 | 72,709.7 | 0 / 0 / 0 |
| run-2 | 71,601 | 71,630.9 | 0.04% | 71,861 | 72,010.7 | 0 / 0 / 0 |
| run-3 | 77,985 | 78,245.5 | 0.33% | 78,057 | 78,341.8 | 0 / 0 / 0 |

The template is above the exact figure in every run. `increase()` extrapolates the counters' average rate to the
window's edges, and the window includes the k6 container's start, when no requests were sent yet. Against k6's
exact denominator the template would give 100.04%–100.33%, which is why the published figure is the exact
difference (D-174).

### 4.3 Populates

`ledger_idempotency_cache_populate_total{result}`, exact differences over the same phase (information, D-139):

| Run | written | exists | skipped_short_life | unavailable |
|---|---|---|---|---|
| run-1 | 72,601 | 0 | 0 | 0 |
| run-2 | 71,861 | 0 | 0 | 0 |
| run-3 | 78,057 | 0 | 0 | 0 |

Every fresh key's owner wrote its entry. No replay reached the DB path, so no DB replay tried a populate (`exists`
0).

## 5. Conclusions

- **With Redis up and no command timeout, every replay was served from Redis:** 100.00% in each of 3 runs, at this
  mix (50% replays of each VU's own completed keys), 8 VUs × 180 s, 797–867 requests/s on this machine.
- **No replay differed from its original** in status, body, Content-Type or Location (D-044, D-063, D-139), over
  222,000 replays. Mismatch and unparseable were 0.
- **What this doesn't cover:**
  - Replays here always follow their original's completed response, from the same client. Concurrent duplicates
    of an in-flight key are proven elsewhere (`ConcurrentIdempotentTransferTest`, `IdempotencyFastPathTest`).
  - A Redis outage, or a command timeout that opens the 1 s bypass, would turn replays into bypasses served from
    the DB (D-137, D-150). None happened in these runs. M5's report records such bypasses after one command
    timeout with Redis up ([m5-cache-benchmark.md §2](m5-cache-benchmark.md#2-environment), C-paused-1).
- **Not M8's figures.** One laptop, one API instance, one invocation; the replay share is a parameter, and the hit
  rate means nothing without it.
