# M5 cache benchmark

The balance cache measured three ways (D-146; method in [docs/design/cache-invalidation.md §8](../design/cache-invalidation.md#8-benchmark-definitions-d-146)):
- **Mode A:** invalidate-on-commit.
- **Mode B:** TTL-only.
- **Mode C:** mode A with Redis stopped or paused mid-run.

Every number here is test-load data from one Windows laptop: not M8's figures, and not a capacity claim. Numbers leave this report only through the closeout's Measured-numbers rows (D-015).

Evidence: [`docs/load-tests/raw/m5/`](raw/m5/), one folder per run (`<mode>-<run>/`). Each folder holds `k6-summary.json`, `counters.json`, `validity.json`, `env.json` and `redis-info-{before,after}.txt`. The superseded first set is in [`raw/m5/superseded-1/`](raw/m5/superseded-1/). Service logs and k6's stdout aren't committed (`.gitignore`).

## 1. Setup

| | |
|---|---|
| Run | 2026-12-05 12:36–13:19 America/Phoenix, one invocation, 12 runs in sequence |
| Harness commit | `ec2d53f` (`main` after PR #87, from every run's `env.json`), not a branch build |
| Command | `.\scripts\bench-cache.ps1 -Modes A,B,C-stopped,C-paused -Runs 3 -DurationSeconds 180 -Vus 8 -OutageStartSeconds 60 -OutageSeconds 30` |
| Hardware (D-024) | 12th Gen Intel Core i5-1240P, 16 logical CPUs, 15.7 GB RAM |
| OS | Microsoft Windows 11 Home Single Language |
| Docker Desktop | engine 29.7.2; 16 CPUs and 8,164,069,376 bytes (7.6 GiB) of memory for its VM |
| k6 | `k6 v2.3.0 (commit/e088784614, go1.27.1, linux/amd64)`, image `grafana/k6:2.3.0`, reaching the API through `host.docker.internal` |
| CPU load at start | not recorded: the runner doesn't capture it |
| Stack | ledger-api (jar) and the settlement worker run on the host; Postgres, Kafka and Redis run in Compose. Host clients address every dependency as `127.0.0.1`. |
| Kafka host listener | advertised as `EXTERNAL://127.0.0.1:9092` at `ec2d53f` (D-154, PR #86) |
| Bench-time API flags (`env.json`) | `management.endpoints.web.exposure.include=health,metrics` (the counters), `server.tomcat.max-keep-alive-requests=-1` (one connection per VU, BUG-017). Mode B adds `ledger.cache.balance.ttl=1s` and `ledger.cache.balance.invalidation=false`. Production keeps Tomcat's default. |
| Workload | 8 VUs × 180 s per run, seed 42, 3 customers + 1 merchant per VU (32 accounts), start balance 100,000.00 per customer |
| Weights | deposit 10, authorize 15, owned (judged) read 50, foreign read 25. 20% of authorizes are declines (cents = 13). Each iteration first polls up to 10 of the VU's pending payments. |
| Read:write ratio | balance reads : writes = 3.00–3.02 : 1 in every run. Payment-status polls (`GET /v1/payments/{id}`, uncached DB reads) are a further 90.4–90.6% of all requests. The count is all requests − balance reads − writes − 56 setup requests. |
| Request rate | 827–1,023 requests/s overall; 59.4–72.5 balance reads/s; 19.8–24.1 writes/s (k6's rates per run) |
| Outage (mode C) | Redis stopped (`docker compose stop redis`) or paused (`… pause redis`) 60 s after k6 starts, for 30 s (measured windows in §4.4) |
| Before each run | Flush Redis; start the API and wait for health; warm its Redis gateway (§2); wait for the topics; commit the worker group at the topic's end; start the worker; check the mode guard; wait for lag 0 (design doc §8.2). |

## 2. Environment

- **Every new connection crosses Docker Desktop's port forwarding.** That covers every host-run service connection (the jar and the worker to Compose's Redis, Postgres and Kafka) and every k6 request (container to `host.docker.internal`).
- **In the first set, that forwarding stalled about 1% of new connections:** 161 of 1,551,804 requests failed with `dial: i/o timeout`, and some connections that did succeed took 11–19 s (BUG-017's Notes).
- **This set held one connection per VU:**
  - 9 new connections per run (8 VUs plus setup's);
  - connects of at most 23.6 ms;
  - 0 requests with no response and 0 failed requests (§4.5).
- **The API's lazy first Redis connect failed in 6 of 12 runs** (A-1, A-2, A-3, B-1, B-3, C-paused-3: `Redis CONNECT failed` in `api.log`, 1.7–3.7 s after the API started). The warm-up absorbed each one before the first counter snapshot, in 5 reads over 2.3–3.2 s. In the other six runs the warm-up answered in 1 read.
- **One Redis command timeout with Redis up was counted in this set:** C-paused-1 at 13:09:42, an `MGET` 48 s before its pause. It opened a 1 s bypass: 18 balance-read bypasses and 6 idempotency-cache bypasses in that run's pre-outage segment.
- **What this setup can't separate:** Redis command timeouts on this machine (T5, T13, the first set, and C-paused-1 here) can't be split into in-JVM contention versus forwarding stalls.

## 3. Validity

Every run of both sets is listed. Nothing was dropped.

### 3.1 This set: 12 of 12 valid and passing

Every run met all of the following:
- every judged read completed;
- Redis `evicted_keys` was unchanged (0 → 0);
- the mode guard passed;
- both services sent invalidations (A, and C outside the outage), or none at all (B);
- k6 exited 0 (no stale miss or stale bypass);
- in B, stale hits > 0 (the positive control).

| Run | Valid | Passed | Invalidations judged on |
|---|---|---|---|
| A-1, A-2, A-3 | yes | yes | the whole run |
| B-1, B-2, B-3 | yes | yes | the whole run |
| C-stopped-1, -2, -3 | yes | yes | outside the outage (pre + post segments) |
| C-paused-1, -2, -3 | yes | yes | outside the outage (pre + post segments) |

### 3.2 Superseded: the first set (2026-11-22 22:12–22:55)

This set was run at harness commit `948b156` (`main` after PR #86), before PR #87. It had no keep-alive flag, no gateway warm-up, no outage segments, and the old mode-A rule. Its files were read from `raw/m5/superseded-1/`.

The whole set is superseded and none of its numbers are used in §4:
- **BUG-017:** the old rule misclassified A-1.
- **Dial timeouts:** four runs were invalidated by dial timeouts on judged reads. The other seven had the same timeouts, so the whole set ran under conditions §2 describes.

| Run | Valid | Invalid because | Judged reads | Judged reads incomplete | `dial: i/o timeout` (k6.err) | Largest connect (ms) | API invalidations sent / failed | Worker invalidations sent / failed | API read bypasses | Stale hit / miss / bypass |
|---|---|---|---|---|---|---|---|---|---|---|
| A-1 | **no** | `judged reads did not complete`; `API invalidations failed with Redis up (13.0)`: BUG-017's misclassification (13 failures during k6 setup, from the lazy first connect) | 2,633 | 1 | 13 | 19,408 | 3,331 / 13 | 1,920 / 0 | 12 | 0 / 0 / 0 |
| A-2 | yes | — | 3,984 | 0 | 15 | 11,361 | 4,439 / 0 | 2,659 / 0 | 0 | 0 / 0 / 0 |
| A-3 | **no** | `judged reads did not complete` (dial timeout on a judged read) | 3,097 | 1 | 22 | 14 | 3,453 / 0 | 2,057 / 0 | 0 | 1 / 0 / 0 |
| B-1 | **no** | `judged reads did not complete` (dial timeout on a judged read) | 2,775 | 1 | 14 | 11,397 | 0 / 0 | 0 / 0 | 35 | 874 / 0 / 0 |
| B-2 | **no** | `judged reads did not complete` (dial timeout on a judged read) | 3,008 | 1 | 8 | 19,571 | 0 / 0 | 0 / 0 | 0 | 1,277 / 0 / 0 |
| B-3 | yes | — | 3,355 | 0 | 16 | 19,592 | 0 / 0 | 0 / 0 | 0 | 1,481 / 0 / 0 |
| C-stopped-1 | **no** | `judged reads did not complete` (dial timeouts on 2 judged reads) | 3,052 | 2 | 16 | 19,576 | 3,105 / 222 | 1,798 / 125 | 723 | 0 / 0 / 0 |
| C-stopped-2 | yes | — | 2,716 | 0 | 10 | 11,364 | 3,628 / 571 | 2,406 / 117 | 1,667 | 0 / 0 / 0 |
| C-stopped-3 | yes | — | 1,788 | 0 | 16 | 28 | 3,245 / 298 | 2,041 / 84 | 944 | 0 / 0 / 0 |
| C-paused-1 | yes | — | 2,070 | 0 | 7 | 19,473 | 3,046 / 627 | 1,915 / 178 | 1,946 | 0 / 0 / 0 |
| C-paused-2 | yes | — | 3,300 | 0 | 15 | 11,150 | 3,520 / 241 | 2,003 / 150 | 789 | 1 / 0 / 0 |
| C-paused-3 | yes | — | 2,894 | 0 | 9 | 19,419 | 3,348 / 661 | 2,122 / 186 | 1,927 | 0 / 0 / 0 |

**Stale hits recorded in the superseded set:**
- **A-3 and C-paused-2** recorded 1 stale hit each, with no stale misses or bypasses. They're listed so they aren't lost. They're unattributed: the set is superseded, and its logs carry no per-read detail.
- **The new set's A and C-paused runs** recorded none (§4.6).

## 4. Results (this set)

Definitions:
- **Hit rate** = hits / (hits + misses + bypasses + unparseable), from the API's `ledger.balance.cache.read{result}` counters over all balance reads, judged and foreign. Every request returned an expected status (`http_req_failed` 0 in every run), so every balance read is a 200.
  - **Cross-check:** the API's balance-read count equals k6's exactly in A and B. In C it's 5 (stopped) or 4 (paused) higher: the recovery probe's reads, which land in the outage segment.
- **Judged-only hit rate:** not recorded. k6's summary export drops the `x_cache` breakdown of judged reads (BUG-018, open).
- **Stale hits by account role:** not recorded for the same reason (BUG-018); per-run totals only.

### 4.1 Per run

| Run | Judged reads | Balance reads (API) | Hits / misses / bypasses | Hit rate | Stale hit / miss / bypass | API invalidations sent / failed | Worker invalidations sent / failed | Populates refused (stale token) |
|---|---|---|---|---|---|---|---|---|
| A-1 | 2,018 | 11,553 | 6,570 / 4,983 / 0 | 56.9% | 0 / 0 / 0 | 3,869 / 0 | 2,136 / 0 | 32 |
| A-2 | 2,086 | 13,183 | 7,548 / 5,635 / 0 | 57.3% | 0 / 0 / 0 | 4,410 / 0 | 2,431 / 0 | 26 |
| A-3 | 1,910 | 10,896 | 6,297 / 4,599 / 0 | 57.8% | 0 / 0 / 0 | 3,653 / 0 | 1,980 / 0 | 18 |
| B-1 | 2,311 | 13,131 | 9,157 / 3,974 / 0 | 69.7% | 594 / 0 / 0 | 0 / 0 | 0 / 0 | 0 |
| B-2 | 2,426 | 12,548 | 8,642 / 3,906 / 0 | 68.9% | 578 / 0 / 0 | 0 / 0 | 0 / 0 | 0 |
| B-3 | 1,801 | 12,071 | 8,202 / 3,869 / 0 | 67.9% | 390 / 0 / 0 | 0 / 0 | 0 / 0 | 0 |
| C-stopped-1 | 1,065 | 11,794 | 5,453 / 4,000 / 2,341 | 46.2% | 0 / 0 / 0 | 3,186 / 759 | 1,724 / 112 | 27 |
| C-stopped-2 | 1,077 | 11,709 | 5,396 / 3,984 / 2,329 | 46.1% | 0 / 0 / 0 | 3,145 / 771 | 1,719 / 111 | 23 |
| C-stopped-3 | 1,115 | 11,893 | 5,696 / 4,136 / 2,061 | 47.9% | 0 / 0 / 0 | 3,261 / 716 | 1,806 / 109 | 23 |
| C-paused-1 | 1,255 | 11,467 | 5,407 / 4,077 / 1,983 | 47.2% | 0 / 0 / 0 | 3,218 / 628 | 1,746 / 178 | 15 |
| C-paused-2 | 1,183 | 12,134 | 5,864 / 4,321 / 1,949 | 48.3% | 0 / 0 / 0 | 3,422 / 635 | 1,854 / 178 | 23 |
| C-paused-3 | 1,169 | 12,120 | 5,776 / 4,256 / 2,088 | 47.7% | 0 / 0 / 0 | 3,370 / 684 | 1,847 / 184 | 23 |

- **Stale share in B:** 25.7%, 23.8% and 21.7% of judged reads per run (1,562 of 6,538 over the three).
- **A:** 0 stale reads of 6,014 judged reads. **C:** 0 of 6,864.
- **C's invalidation failures** above are whole-run totals. Outside the outage both services had 0 failures; see §4.4.
- **Populates refused:** a populate whose token had changed since its read. This is the populate-race guard (design doc §4). B refuses none because nothing changes a token there.

### 4.2 Per mode: 3-run range

| Mode | Judged reads | Hit rate | Stale hit / miss / bypass | API read bypasses | API invalidations sent / failed | Worker invalidations sent / failed | Settle wait p50 / p95 (ms) | Release wait p50 / p95 (ms) | HTTP request p50 / p95 (ms) |
|---|---|---|---|---|---|---|---|---|---|
| A | 1,910–2,086 | 56.9%–57.8% | 0 / 0 / 0 | 0 | 3,653–4,410 / 0 | 1,980–2,431 / 0 | 9,507–9,644 / 15,201–17,163 | 9,325–9,624 / 15,572–17,183 | 5.23–5.87 / 12.61–18.99 |
| B | 1,801–2,426 | 67.9%–69.7% | 390–594 / 0 / 0 | 0 | 0 / 0 | 0 / 0 | 8,336–10,524 / 12,471–18,539 | 8,274–10,210 / 12,177–19,664 | 5.07–5.52 / 14.33–15.18 |
| C-stopped | 1,065–1,115 | 46.1%–47.9% | 0 / 0 / 0 | 2,061–2,341 | 3,145–3,261 / 716–771 | 1,719–1,806 / 109–112 | 32,114–34,577 / 48,300–51,965 | 32,809–34,479 / 47,323–52,250 | 5.58–5.93 / 13.90–15.32 |
| C-paused | 1,169–1,255 | 47.2%–48.3% | 0 / 0 / 0 | 1,949–2,088 | 3,218–3,422 / 628–684 | 1,746–1,854 / 178–184 | 20,602–23,066 / 36,028–42,497 | 20,856–22,868 / 34,850–43,034 | 5.42–5.72 / 13.14–15.00 |

### 4.3 Waits and request latency per run (test-load data, not M8)

- **Settle and release waits** run from the authorize response to the VU first seeing `SETTLED` or `FAILED` on a poll. They include the simulated processor and the poll cadence.
- **HTTP request duration** covers every request (polls, reads, writes) over the whole run.

| Run | Settle wait p50 / p95 (ms) | Release wait p50 / p95 (ms) | HTTP request p50 / p95 (ms) | Requests | Balance reads : writes |
|---|---|---|---|---|---|
| A-1 | 9,507 / 15,578 | 9,624 / 15,897 | 5.87 / 16.18 | 161,510 | 3.00 : 1 |
| A-2 | 9,644 / 15,201 | 9,400 / 15,572 | 5.23 / 12.61 | 185,946 | 3.01 : 1 |
| A-3 | 9,623 / 17,163 | 9,325 / 17,183 | 5.85 / 18.99 | 151,584 | 3.00 : 1 |
| B-1 | 8,770 / 13,239 | 8,432 / 12,905 | 5.07 / 14.45 | 184,579 | 3.01 : 1 |
| B-2 | 8,336 / 12,471 | 8,274 / 12,177 | 5.52 / 14.33 | 175,300 | 3.02 : 1 |
| B-3 | 10,524 / 18,539 | 10,210 / 19,664 | 5.44 / 15.18 | 169,429 | 3.00 : 1 |
| C-stopped-1 | 32,114 / 48,300 | 32,809 / 47,323 | 5.58 / 15.32 | 165,744 | 3.01 : 1 |
| C-stopped-2 | 34,577 / 51,965 | 34,479 / 52,250 | 5.82 / 14.97 | 164,206 | 3.01 : 1 |
| C-stopped-3 | 32,790 / 48,594 | 33,040 / 49,560 | 5.93 / 13.90 | 168,177 | 3.01 : 1 |
| C-paused-1 | 20,602 / 36,028 | 20,856 / 35,744 | 5.72 / 15.00 | 160,624 | 3.00 : 1 |
| C-paused-2 | 22,921 / 36,366 | 22,868 / 34,850 | 5.42 / 13.17 | 171,462 | 3.01 : 1 |
| C-paused-3 | 23,066 / 42,497 | 22,470 / 43,034 | 5.43 / 13.14 | 171,705 | 3.01 : 1 |

k6's summary is whole-run, so request latency during the outage window alone isn't recorded.

### 4.4 Mode C by segment

Each segment is bounded by the runner's counter snapshots:
- **pre:** before k6 starts → outage start (k6 setup plus about 60 s of load);
- **outage:** outage start → the recovery probe answering from Redis again;
- **post:** recovery → k6's end.

The outage segment's failures, bypasses and refused writes are the result being measured, not noise. Its few hits and misses come from two moments: after the outage-start snapshot, before Redis actually went down; and after it came back, before the recovery snapshot (the probe's own 4–5 misses among them).

| Run | Segment | Balance reads | Hits / misses / bypasses | Hit rate | API invalidations sent / failed | Worker invalidations sent / failed | Idempotency-cache bypasses | Populates written / refused (stale token) / unavailable |
|---|---|---|---|---|---|---|---|---|
| C-stopped-1 | pre | 3,453 | 1,999 / 1,454 / 0 | 57.9% | 1,189 / 0 | 574 / 0 | 0 | 1,448 / 6 / 0 |
| C-stopped-1 | outage | 2,388 | 15 / 32 / 2,341 | 0.6% | 38 / 759 | 20 / 112 | 780 | 32 / 0 / 0 |
| C-stopped-1 | post | 5,953 | 3,439 / 2,514 / 0 | 57.8% | 1,959 / 0 | 1,130 / 0 | 0 | 2,493 / 21 / 0 |
| C-stopped-2 | pre | 3,655 | 2,124 / 1,531 / 0 | 58.1% | 1,246 / 0 | 616 / 0 | 0 | 1,523 / 8 / 0 |
| C-stopped-2 | outage | 2,380 | 28 / 23 / 2,329 | 1.2% | 29 / 771 | 18 / 111 | 794 | 24 / 0 / 0 |
| C-stopped-2 | post | 5,674 | 3,244 / 2,430 / 0 | 57.2% | 1,870 / 0 | 1,085 / 0 | 0 | 2,414 / 15 / 0 |
| C-stopped-3 | pre | 4,488 | 2,664 / 1,824 / 0 | 59.4% | 1,515 / 0 | 749 / 0 | 0 | 1,808 / 16 / 0 |
| C-stopped-3 | outage | 2,109 | 23 / 25 / 2,061 | 1.1% | 28 / 716 | 18 / 109 | 730 | 25 / 0 / 0 |
| C-stopped-3 | post | 5,296 | 3,009 / 2,287 / 0 | 56.8% | 1,718 / 0 | 1,039 / 0 | 0 | 2,280 / 7 / 0 |
| C-paused-1 | pre | 3,462 | 1,997 / 1,447 / 18 | 57.7% | 1,189 / 0 | 590 / 0 | 6 | 1,442 / 5 / 0 |
| C-paused-1 | outage | 2,006 | 18 / 23 / 1,965 | 0.9% | 40 / 628 | 22 / 178 | 655 | 22 / 0 / 1 |
| C-paused-1 | post | 5,999 | 3,392 / 2,607 / 0 | 56.5% | 1,989 / 0 | 1,134 / 0 | 0 | 2,597 / 10 / 0 |
| C-paused-2 | pre | 4,269 | 2,495 / 1,774 / 0 | 58.4% | 1,432 / 0 | 711 / 0 | 0 | 1,764 / 10 / 0 |
| C-paused-2 | outage | 1,975 | 13 / 13 / 1,949 | 0.7% | 48 / 635 | 19 / 178 | 669 | 14 / 0 / 0 |
| C-paused-2 | post | 5,890 | 3,356 / 2,534 / 0 | 57.0% | 1,942 / 0 | 1,124 / 0 | 0 | 2,520 / 13 / 0 |
| C-paused-3 | pre | 4,127 | 2,446 / 1,681 / 0 | 59.3% | 1,388 / 0 | 687 / 0 | 0 | 1,674 / 8 / 0 |
| C-paused-3 | outage | 2,128 | 19 / 21 / 2,088 | 0.9% | 41 / 684 | 25 / 184 | 716 | 21 / 0 / 0 |
| C-paused-3 | post | 5,865 | 3,311 / 2,554 / 0 | 56.5% | 1,941 / 0 | 1,135 / 0 | 0 | 2,538 / 15 / 0 |

**Outage duration and recovery:**

| Run | Redis down (stop/pause issued → start/unpause returned) | Back → recovery probe answered from Redis | Probe reads (X-Cache) |
|---|---|---|---|
| C-stopped-1 | 32.1 s | 1.32 s | 5 (miss) |
| C-stopped-2 | 32.1 s | 1.31 s | 5 (miss) |
| C-stopped-3 | 32.0 s | 1.27 s | 5 (miss) |
| C-paused-1 | 31.0 s | 1.07 s | 4 (miss) |
| C-paused-2 | 31.0 s | 1.00 s | 4 (miss) |
| C-paused-3 | 31.1 s | 1.01 s | 4 (miss) |

The configured outage is 30 s; the extra 1.0–2.1 s is the compose commands' own time.

**What the segments show:**
- **Before and after the outage**, both services' invalidations had 0 failures, and the hit rate (56.5%–59.4%) matches mode A's (56.9%–57.8%).
- **During the outage**, 97.7%–98.7% of balance reads bypassed Redis to the DB (hit rate 0.6%–1.2%).
  - 93%–96% of API invalidation attempts failed: 716–771 of 744–800 when stopped, 628–684 of 668–725 when paused.
  - Idempotency-cache reads were 655–794 bypasses against 8–16 misses per outage segment. The table above shows the bypasses; the misses are in `counters.json`.
- **The worker's invalidation attempts fell during the outage:** 127–132 when stopped and 197–209 when paused, over the 32.0–33.4 s outage segment. That compares with 574–749 in the about 60 s pre segment.
  - This tracks the whole-run settle and release waits (§4.3), which rose from mode A's 9.5–9.6 s (p50) to 32.1–34.6 s when stopped and 20.6–23.1 s when paused.
  - The pre segment also includes k6's setup, so the before/after rates are approximate. They're about 10–12 attempts/s before and about 4/s (stopped) or 6/s (paused) during.

### 4.5 Connections and warm-up per run

| Run | New connections | No response | Failed requests | Largest connect (ms) | Warm-up reads / ms | Redis `evicted_keys` before → after |
|---|---|---|---|---|---|---|
| A-1 | 9 | 0 | 0 | 7.0 | 5 / 3,202 | 0 → 0 |
| A-2 | 9 | 0 | 0 | 13.0 | 5 / 2,314 | 0 → 0 |
| A-3 | 9 | 0 | 0 | 23.6 | 5 / 2,690 | 0 → 0 |
| B-1 | 9 | 0 | 0 | 8.0 | 5 / 2,342 | 0 → 0 |
| B-2 | 9 | 0 | 0 | 7.4 | 1 / 860 | 0 → 0 |
| B-3 | 9 | 0 | 0 | 7.4 | 5 / 2,280 | 0 → 0 |
| C-stopped-1 | 9 | 0 | 0 | 14.5 | 1 / 1,009 | 0 → 0 |
| C-stopped-2 | 9 | 0 | 0 | 8.4 | 1 / 997 | 0 → 0 |
| C-stopped-3 | 9 | 0 | 0 | 6.6 | 1 / 1,087 | 0 → 0 |
| C-paused-1 | 9 | 0 | 0 | 4.3 | 1 / 1,074 | 0 → 0 |
| C-paused-2 | 9 | 0 | 0 | 7.7 | 1 / 1,043 | 0 → 0 |
| C-paused-3 | 9 | 0 | 0 | 8.4 | 5 / 2,287 | 0 → 0 |

### 4.6 Stale-hit attribution

- **Mode A:** no stale hits in any run, so there is nothing to attribute to the commit→invalidate window. The window exists, but no judged read landed in it in this data.
- **Mode C-paused:** no stale hits in any run. Design doc §8.1 expected some, up to the value TTL, from worker invalidations lost during the pause (§1.5, §5 row 2c, T11). The worker did fail 178–184 invalidations per outage segment, but no judged read served a stale value. So **the 60 s TTL bound was not exercised by this data.**
- **Mode C-stopped:** no stale hits either.
- **Mode B:** 390–594 stale hits per run. These are the positive control (TTL-only, 1 s): the judge sees staleness when it's there. Their customer/merchant split isn't recorded (BUG-018).
- **Every mode:** stale misses and stale bypasses (DB reads) are 0 in every run (§8.6).

## 5. T15 checkpoint (open issue from T5 and T13)

The question was whether mode A's Redis bypasses distort the A/B comparison.
- **Mode A had 0 API read bypasses in all three runs**, and 0 failed invalidations in either service.
- With Redis up, bypasses appeared in one run of the whole set: C-paused-1's pre segment, 18 reads from one command timeout (§2).
- So bypasses don't distort the A/B comparison.

**No D-137 change from this data; a Linux measurement (CI or M9) is still needed to separate contention from forwarding.**

## 6. Conclusions

On this machine, at this load (8 VUs, balance reads : writes ≈ 3 : 1, 32 accounts):

1. **Invalidate-on-commit (A)** served **0 stale reads in 6,014 judged reads**, with an overall hit rate of 56.9%–57.8%.
2. **TTL-only at 1 s (B)** served **1,562 stale reads in 6,538 judged reads** (21.7%–25.7% per run), with a higher overall hit rate of 67.9%–69.7%. B's hits include those stale ones.
3. **With Redis down (C):**
   - Correctness held: 0 stale reads of any kind, every request answered, and both services' invalidations clean again within 1.0–1.3 s of Redis returning.
   - The cost: 97.7%–98.7% of balance reads went to the DB during the outage (whole-run hit rate 46.1%–48.3%).
   - Whole-run HTTP p50/p95 stayed within mode A's range (C 5.42–5.93 / 13.14–15.32 ms vs A 5.23–5.87 / 12.61–18.99 ms).
   - The worker's throughput fell while Redis was down, and settle and release waits (p50) rose from 9.5–9.6 s to 32.1–34.6 s (stopped) and 20.6–23.1 s (paused).
   - Outage-window request latency alone isn't recorded (§4.3).
4. **Not shown by this data:**
   - stale hits in A or C-paused, so neither the commit→invalidate window nor the TTL bound after lost worker invalidations was exercised;
   - the judged-only hit rate and the stale-hit role split (BUG-018).
