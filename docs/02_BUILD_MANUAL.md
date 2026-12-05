# Ledger Service — Build Manual

> HOW the project gets built: environment, repo layout, and the working loop between the claude.ai **Ledger Service** project and Claude Code in VS Code.
> Environment: Windows · VS Code · PowerShell · Java 21 (Temurin) · Python 3.13 (`python`) · Node 22 · Docker Desktop · native Postgres 18 already on :5432.

---

## 1. Two tools, two jobs

| Where | Role | Use it for |
|---|---|---|
| **claude.ai → Ledger Service project** | Architect, reviewer, tutor | Milestone kickoff plans, design questions, reviewing diffs Claude Code produced, debugging from logs, writing docs (design doc, postmortem, README), interview drills |
| **Claude Code in VS Code** (repo root, reads `CLAUDE.md`) | Implementer | Writing code, migrations, tests, Compose, CI; running tests |

Rule: **plans and explanations come from the project chat; keystrokes come from Claude Code.** Paste Claude Code's plan or diff into the project chat whenever a load-bearing piece is touched (trigger, idempotency, lock ordering, outbox, consumer dedup, reconciliation).

---

## 2. One-time setup of the claude.ai project

1. **Custom instructions:** paste the contents of `00_PROJECT_INSTRUCTIONS.md`.
2. **Upload to project knowledge:**
   - `01_LEDGER_SPEC.md`
   - `02_BUILD_MANUAL.md` (this file)
   - `03_INTERVIEW_GATE.md`
   - `PROGRESS.md` (seed copy; re-upload at every milestone close)
   - `04_RESUME_ALIGNMENT.md` (produced by the Resume Optimization project — see §8)
3. **Do not upload** the old Project Specs PDF — it covers WMP and Data Den too, and `01_LEDGER_SPEC.md` supersedes its Ledger section. Two versions of the truth in knowledge = Claude picks the wrong one.

---

## 3. One-time machine setup (PowerShell)

```powershell
# Repo
mkdir C:\Users\Aryan\Projects\ledger-service
cd C:\Users\Aryan\Projects\ledger-service
git init
git branch -M main

# Docker Desktop: Settings → Resources → give it at least 6 GB RAM (Kafka + Postgres + Grafana + Java + Python)

# Sanity checks
java -version        # 21.x
python --version     # 3.13.x
node --version       # v22.x
docker compose version
```

Spring Boot app (`services/ledger-api`): generate at **start.spring.io** — Maven, Java 21, default stable Boot version, group `dev.aryanyeole`, artifact `ledger-api`. Dependencies: Spring Web, Validation, JDBC API, PostgreSQL Driver, Flyway Migration, Spring for Apache Kafka, Spring Boot Actuator, Testcontainers. (Add springdoc, Micrometer Prometheus, Redis, logstash-logback-encoder at their milestones.) Unzip into `services/ledger-api`. Always use the wrapper: `.\mvnw.cmd`, never a global `mvn`.

Python worker (`services/settlement-worker`):
```powershell
cd services\settlement-worker
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"     # after pyproject.toml exists
```

Dashboard (`services/dashboard`, at M7):
```powershell
cd services
npm create vite@latest dashboard -- --template react-ts
```

Line endings — commit this `.gitattributes` on day 1 or shell scripts inside Linux containers break on CRLF:
```
* text=auto
*.sh text eol=lf
*.sql text eol=lf
mvnw text eol=lf
```

---

## 4. Repo layout (monorepo, D-001)

```
ledger-service/
├─ README.md                    # the recruiter-facing front door
├─ CLAUDE.md                    # Claude Code operating rules
├─ docker-compose.yml           # full local stack
├─ .env.example                 # never commit .env
├─ .gitattributes
├─ .github/workflows/ci.yml
├─ docs/
│  ├─ PROGRESS.md               # milestone status, decision log, measured numbers
│  ├─ DESIGN.md                 # system-design-interview doc (M9)
│  ├─ design/                   # focused notes (cache-invalidation.md, idempotency.md, ...)
│  ├─ load-tests/               # k6 reports
│  ├─ postmortems/
│  └─ screenshots/
├─ services/
│  ├─ ledger-api/               # Spring Boot; OWNS Flyway migrations
│  ├─ settlement-worker/        # Python; never runs migrations
│  └─ dashboard/                # React + TS
├─ infra/
│  ├─ postgres/init/            # DB roles (ledger_api_owner, settlement_worker)
│  ├─ prometheus/ (prometheus.yml, alerts.yml)
│  ├─ grafana/ (provisioning/, dashboards/ledger.json)
│  └─ k6/
└─ scripts/                     # PowerShell: chaos-*.ps1, seed.ps1, reset.ps1
```

### Local ports
| Thing | Host port |
|---|---|
| Postgres (container) | **5433** (5432 is taken by native Postgres 18) |
| Kafka | 9092 (host listener, 127.0.0.1 only); containers use kafka:29092; controller 9093 not published |
| Redis | 6379 |
| ledger-api | 8080 |
| worker metrics | 8000 |
| Prometheus | 9090 |
| Grafana | 3000 |
| dashboard (Vite dev) | 5173 |

All published host ports bind to 127.0.0.1 only (D-029). Host-side clients address them as 127.0.0.1, not localhost:
Windows resolves localhost to ::1 first, and redis-py's 200 ms connect timeout expires on ::1 before it falls back (found
in M5 T14); Postgres and Kafka clients lose ~2 s to the refused ::1 port. Containers keep service names.

Compose project name: ledger-service (fixed via top-level `name:`)

Kafka in Compose needs **two listeners**: one advertised as `kafka:<internal port>` for containers, one as `127.0.0.1:9092` for tools/tests on Windows (not `localhost:9092`: Windows resolves localhost to ::1 first and a refused ::1 connection takes ~2 s, so every host client reconnect after bootstrap took that detour; D-154). Getting this wrong is the #1 Compose Kafka bug — if a client connects then hangs, check advertised listeners first.

---

## 5. The milestone loop (every milestone, no exceptions)

### Step 1 — Kickoff (new chat in the claude.ai project, named `M<n> — <title>`)
```
Kickoff M<n>: <title>.
Current state: <paste the "Status" table and last 5 Decision Log rows from PROGRESS.md>
Give me:
1. The concept briefing for this milestone — what I must understand before code exists (max 1 page).
2. An ordered task list sized for Claude Code sessions (each task = one commit).
3. The exact proof artifact(s) and their assertions.
4. The 3 ways this milestone usually goes wrong.
Do not write implementation code yet.
```

### Step 2 — Predict before you run
Before the proof test runs for the first time, write down (in the chat) what you expect to happen and why. For the concurrency test: how many requests block, on what, and what each thread receives. Being wrong here is the most valuable thing that happens all milestone.

### Step 3 — Implement with Claude Code
In VS Code, per task:
```
Task <k> of M<n>: <task text from kickoff>.
Follow CLAUDE.md. Show me the plan first, then implement. Run the relevant tests.
Stop after this task — one commit.
```
For load-bearing pieces, paste Claude Code's plan into the project chat before approving it: `Review this plan against 01_LEDGER_SPEC.md §<x>. What's wrong or missing?`

### Step 4 — Teach-back (gate)
```
Quiz me on M<n> using 03_INTERVIEW_GATE.md. One question at a time. Don't give the answer until I've tried.
Grade each answer: complete / missing <x> / wrong. At the end list what I need to re-study.
```
Milestone is not done until every question is "complete."

### Step 5 — Close out
```
Close out M<n>. Produce the updated PROGRESS.md in full: status table, new Decision Log rows (decision, why, alternative rejected), measured numbers filled in, open issues. Then a 3-line commit-message summary.
```
Commit `docs/PROGRESS.md` to the repo, then **replace** `PROGRESS.md` in project knowledge with the new version.

---

## 6. Engineering conventions

- **Money:** `BigDecimal` (Java), `Decimal` (Python), strings in JSON/TS. Never `double`, `float`, `Number`. Rounding is always explicit (`HALF_EVEN`, scale 2 at the API edge).
- **Migrations:** Flyway in `ledger-api` only. Never edit an applied migration — add a new one.
- **Transactions:** every multi-statement write has an explicit boundary; lock accounts in ascending id order; no network calls (Kafka, HTTP) inside a DB transaction except the outbox relay's documented pattern.
- **Tests:** integration tests hit real Postgres/Kafka via Testcontainers. No mocking the database for anything touching P1–P3.
- **Commits:** one task = one commit, conventional style (`feat(api): idempotent transfers`). Proof tests get their own commit so they're easy to link from the README.
- **Logs:** JSON, always include `correlation_id`; never log full API keys.
- **Scope:** anything in spec §10 Anti-goals → stop and flag. New dependency → Decision Log entry first.

---

## 7. CI (GitHub Actions, set up at M0, grows each milestone)

Jobs on every push/PR, both on the pinned `ubuntu-24.04` image (D-070; upgrades are explicit PRs):
1. `ledger-api`: `./mvnw verify` (Testcontainers; Docker is available on the runner).
2. `settlement-worker`: builds the ledger-api jar first (`./mvnw -B -q -DskipTests package` in `services/ledger-api`; the worker's tests take their schema from it in migrate-only mode, D-083, D-089), then `pip install -e ".[dev]" -c constraints.txt` + `pytest` with `CRASH_ITERATIONS=5`, `NEGATIVE_CONTROL_ITERATIONS=3` and `LOCK_ORDER_ROUNDS=1`; the reconciliation proofs use their defaults (`RECONCILE_RUNS=20`, `NAIVE_RECON_RUNS=50`). Job timeout 15 minutes (D-134).
3. `dashboard` (from M7): `npm ci && npm run build` (typecheck included).

By M3, CI must run `ConcurrentIdempotentTransferTest` and `test_crash_recovery.py`. Badge goes in the README from day 1.

---

## 8. Bringing in the Resume Optimization context

Chat search is scoped per project, so the Resume project's knowledge has to be exported. Run this **in the Resume Optimization project**, save the output as `04_RESUME_ALIGNMENT.md`, and upload it here.

```
I'm starting the real build of the Ledger Service flagship in a separate Claude project. I need everything this project knows about it, exported as one markdown file named 04_RESUME_ALIGNMENT.md. Work only from the resumes, JDs and chats in this project. Do not invent anything; if something isn't here, say "not found."

Context — the project as it will actually be built: a payments ledger with 3 services (Spring Boot API, Python settlement worker, React/TS dashboard), Kafka, PostgreSQL, Redis, Prometheus/Grafana, Docker Compose, GitHub Actions. Core properties: DB-enforced double-entry invariant, Idempotency-Key with request fingerprinting, transactional outbox + consumer dedup (exactly-once effects), NUMERIC/BigDecimal money, reconciliation job with drift metric, 100-thread concurrency test, k6 load test at 1x/10x, chaos tests + postmortem. Out of scope: Kubernetes, multi-region, real payment provider, multi-currency, inventory domain, more than 3 services.

Sections:
1. Bullets verbatim — every Ledger Service bullet (or the payment/ledger/order-processing project bullets it replaces) on any resume version here, quoted exactly, labeled by resume category.
2. Claims inventory — table: claim (each number, technology, pattern, metric as its own row) | source bullet | artifact that would prove it.
3. JD signal — requirements repeated across the backend, fintech/payments, platform, full-stack and AI JDs here that this project can legitimately demonstrate. Table: requirement | # of JDs | example companies | exact JD phrasing.
4. Out-of-scope claims — any claim on an already-submitted resume that needs something in the out-of-scope list. Flag each.
5. Phrasing bank — JD keywords worth using in the README and final bullets, only for things in scope.
Tables over prose. No advice section.
```

First chat in the Ledger project after uploading it:
```
Reconcile 04_RESUME_ALIGNMENT.md against 01_LEDGER_SPEC.md.
1. Claims the spec already proves (claim → proof artifact).
2. Claims the spec doesn't cover: for each, either (a) the smallest in-scope addition that makes it true, with the milestone it belongs in, or (b) a rewrite of the bullet that matches what will exist.
3. JD requirements with high counts that the spec misses but could cover within the anti-goals.
Output proposed Decision Log rows. Don't change scope beyond §10 without flagging it.
```

---

## 9. Command cheat sheet (PowerShell)

```powershell
docker compose up -d                       # whole stack
docker compose up -d postgres kafka redis  # infra only, run services from IDE
docker compose logs -f settlement-worker
docker compose down -v                     # wipe volumes (fresh DB)

cd services\ledger-api; .\mvnw.cmd spring-boot:run
cd services\ledger-api; .\mvnw.cmd test -Dtest=ConcurrentIdempotentTransferTest

cd services\settlement-worker; .\.venv\Scripts\Activate.ps1; pytest -k crash

# k6, pinned to grafana/k6:2.3.0 (D-146; PowerShell has no `<` redirect; pipe instead; reach the host API via
# host.docker.internal). A script that imports modules is mounted instead of piped (see the cache benchmark below).
Get-Content infra\k6\transfers.js -Raw | docker run --rm -i -e BASE_URL=http://host.docker.internal:8080 grafana/k6:2.3.0 run -

# Cache benchmark (M5, D-146, docs/design/cache-invalidation.md §8). Compose runs postgres, kafka and redis only; the
# script starts the jar (bench-time flags, including server.tomcat.max-keep-alive-requests=-1 so each k6 VU keeps one
# connection), waits for its health, warms its Redis gateway, waits for the relay's topics, commits the worker group at
# the topic's end, starts the worker, applies the mode guard, waits for lag 0, runs k6, then stops both services
# (process trees) and restores Redis if the run took it down. Raw outputs go to <-OutputDir>/<mode>-<run>/ (default
# docs/load-tests/raw/m5): k6 summary and stdout, service logs, counters (before/after; C modes also at outage start
# and after recovery), Redis INFO, env.json with hardware and the bench flags, validity.json (with invalidation
# failures as count and ratio, new connections / failed requests, and `judged`: the judged-only hit rate and stale hits
# by account role, BUG-018). Only the small evidence files are committed (k6-summary.json, counters.json, env.json,
# validity.json, redis-info-*.txt); read each before committing (no secrets). .gitignore keeps the logs, stderr and
# k6's stdout out permanently. A set that is rerun never overwrites the old one: move its runs to
# docs/load-tests/raw/m5/superseded-<n>/ first, and the report lists the superseded set and every invalid run (D-146).
# DB credentials come from the environment if LEDGER_API_APP_PASSWORD, LEDGER_API_OWNER_PASSWORD and
# SETTLEMENT_WORKER_PASSWORD are all set, else from .env; never printed. Exits 1 if any run is invalid or fails.
# Invalid runs are rerun, never silently dropped: the report lists every invalid run with its reason (D-146).
# The harness's own self-test (a stub API; exact -> exit 0, off-by-0.01 reads -> stale counted, exit 99):
# infra\k6\selftest\README.md
# T15's full set (docs/load-tests/m5-cache-benchmark.md §1):
.\scripts\bench-cache.ps1 -Modes A,B,C-stopped,C-paused -Runs 3 -DurationSeconds 180 -Vus 8 -OutageStartSeconds 60 -OutageSeconds 30
# A smoke run goes outside the repo:
.\scripts\bench-cache.ps1 -Modes A -Runs 1 -DurationSeconds 30 -Vus 2 -OutputDir "$env:TEMP\ledger-bench-smoke"
# The stale judge's unit test, in the same image:
docker run --rm -v "${PWD}\infra\k6:/scripts:ro" grafana/k6:2.3.0 run /scripts/lib/judge.test.js
# The runner's invalidation validity rule, against fixtures (BUG-017):
powershell -NoProfile -File scripts\tests\bench-validity.test.ps1
# The k6 export keeps the judged-only hit rate's parts and stale hits by role (BUG-018; stub run, needs Docker):
powershell -NoProfile -File scripts\tests\bench-summary.test.ps1

# psql as the superuser, inside the container (it trusts local connections; no password in shell history)
docker compose exec postgres psql -U ledger -d ledger

# psql as the app role from the host (repo root), password read from .env
$pw = (Select-String -Path .env -Pattern '^LEDGER_API_APP_PASSWORD=(.+)$').Matches[0].Groups[1].Value
& "C:\Program Files\PostgreSQL\18\bin\psql.exe" "postgresql://ledger_api_app:$pw@127.0.0.1:5433/ledger"
```

Proofs and CI evidence (M2):
```powershell
# Soak a concurrency proof locally (CI runs 1 round); report numbers with the machine they ran on (D-067)
cd services\ledger-api; .\mvnw.cmd test "-Dtest=<Test>" "-Dledger.test.concurrency.rounds=20"
# Replay a shuffled round order exactly (seed is printed in the test's summary line)
cd services\ledger-api; .\mvnw.cmd test "-Dtest=OppositeTransfersNoDeadlockTest" "-Dledger.test.shuffle.seed=<seed>"

# Failing first (D-038): run a proof with the guarding migration removed, then paste the Flyway line
cd services\ledger-api; .\mvnw.cmd test "-Dtest=<Test>" "-Dspring.flyway.target=<n-1>"

# Five consecutive CI runs of a branch's latest workflow run (acceptance evidence); stops at the first failure.
# PowerShell does not throw on a native command's exit code, so each watch is checked explicitly.
$branch = "<branch>"
$run = gh run list --branch $branch --limit 1 --json databaseId -q '.[0].databaseId'
if (-not $run) { throw "no CI run found for $branch" }
gh run watch $run --exit-status
if ($LASTEXITCODE -ne 0) { throw "CI run $run failed" }
foreach ($attempt in 2..5) {
    gh run rerun $run
    if ($LASTEXITCODE -ne 0) { throw "could not re-run CI run $run" }
    Start-Sleep -Seconds 10   # let the new attempt register before watching it
    gh run watch $run --exit-status
    if ($LASTEXITCODE -ne 0) { throw "CI run $run failed" }
}
# Per-attempt numbers: gh run view $run --attempt <n> --log | Select-String "CONCURRENCY|DEADLOCK"
```

Several test classes in one run: `-Dtest` takes commas, not `+` (`+` separates methods of one class):
```powershell
cd services\ledger-api; .\mvnw.cmd test "-Dtest=OutboxRelayTest,OutboxRedeliveryTest"
```

Red mutations (D-051): stage first, so `git restore` has an index version to go back to (new files included); restore after each run. A restored file gets a fresh mtime, so Maven recompiles it. After a Java mutation or its restore, rebuild the jar the worker tests use, or their staleness check refuses it.
```powershell
git add -A
# ... mutate, run, record ...
git restore <path>
cd services\ledger-api; .\mvnw.cmd -q -DskipTests package
```

Worker tests and proofs (M3):
```powershell
# The worker's tests build their schema with the ledger-api jar (D-083): package it first, and again after any ledger-api change
cd services\ledger-api; .\mvnw.cmd -q -DskipTests package
cd services\settlement-worker; .\.venv\Scripts\Activate.ps1; pytest
# CI sizes are the defaults: CRASH_ITERATIONS=5, NEGATIVE_CONTROL_ITERATIONS=3, LOCK_ORDER_ROUNDS=1
# Soaks (report each with the machine it ran on; these are the published figures)
$env:CRASH_ITERATIONS = "100"; pytest tests\e2e\test_crash_recovery.py
$env:NEGATIVE_CONTROL_ITERATIONS = "20"; pytest tests\negative_controls
$env:LOCK_ORDER_ROUNDS = "20"; pytest tests\e2e\test_cross_operation_lock_order.py
# Replay a lock-order round's shuffle: LOCK_ORDER_SEED=<seed from the summary line>
Remove-Item Env:CRASH_ITERATIONS, Env:NEGATIVE_CONTROL_ITERATIONS, Env:LOCK_ORDER_ROUNDS, Env:LOCK_ORDER_SEED -ErrorAction SilentlyContinue
```

Worker failure modes and reconciliation (M4):
```powershell
# Package the jar first (D-083), as for M3
cd services\ledger-api; .\mvnw.cmd -q -DskipTests package
cd services\settlement-worker; .\.venv\Scripts\Activate.ps1
pytest tests\failure_modes             # retry, connection loss, dead letters, processor failures (own stacks, D-123)
pytest tests\reconciliation            # drift injection (spec §9) and the snapshot proof
pytest tests\negative_controls         # separate-tx dedup and two-query reconciliation controls
# Soaks (report each with the machine it ran on; these are the published figures)
$env:RECONCILE_RUNS = "2000"; pytest tests\reconciliation\test_reconciliation_snapshot.py
$env:NAIVE_RECON_RUNS = "10000"; pytest tests\negative_controls\test_two_query_reconciliation.py
# Replay the snapshot proof's load: RECONCILE_SNAPSHOT_SEED=<seed from the summary line>
Remove-Item Env:RECONCILE_RUNS, Env:NAIVE_RECON_RUNS, Env:RECONCILE_SNAPSHOT_SEED -ErrorAction SilentlyContinue
```

Removed-test check (CLAUDE.md, D-130):
```powershell
# Per PR, before pushing: every removed or renamed test, with a reason in the PR body
git diff --no-renames main...HEAD -U0 -- services | Select-String -Pattern '^-\s*(@Test|@ParameterizedTest|(async\s+)?def test_\w+|class \w+Test\b)'
# Audit across several merged PRs: per commit, never one range diff (a test added and removed inside the range is invisible)
git log -p --no-renames -U0 <from>..HEAD -- services | Select-String -Pattern '^commit |^-\s*(@Test|@ParameterizedTest|(async\s+)?def test_\w+|class \w+Test\b)'
```

Reading CI history per attempt (BUG-013 lesson: `gh run view --job` reads the latest attempt's archive):
```powershell
gh run view <run> --attempt <n> --log | Select-String "RECONCILE_SNAPSHOT|TWO_QUERY_CONTROL|CONCURRENCY"
```

Redis (M5): after changing Redis's Compose flags (D-138), recreate it with a fresh volume and check them:
```powershell
docker compose up -d --force-recreate --renew-anon-volumes redis   # --force-recreate alone keeps the anonymous /data volume, and Redis loads an existing dump.rdb at startup whatever --save says
docker compose exec redis redis-cli CONFIG GET save                # expect ""
docker compose exec redis redis-cli CONFIG GET appendonly          # expect no
docker compose exec redis redis-cli CONFIG GET maxmemory-policy    # expect allkeys-lru
docker compose exec redis redis-cli DBSIZE                         # expect 0
```
Flush Redis on any Postgres reset or restore (docs/design/cache-invalidation.md §9.1, D-138):
```powershell
docker compose exec redis redis-cli FLUSHALL
```
Drills (design doc §9.2):
```powershell
# Pause: the server accepts bytes but doesn't answer (§5 rows 2-2e). Watch X-Cache: bypass,
# cache_invalidation_failed and reconciliation_lock_unavailable, then resume.
docker compose pause redis
docker compose unpause redis
# Flush mid-run (§5 row 3)
docker compose exec redis redis-cli FLUSHALL
# Inspect
docker compose exec redis redis-cli DBSIZE
docker compose exec redis redis-cli INFO stats | Select-String "evicted_keys"
docker compose exec redis redis-cli PTTL ledger:v1:reconcile:lease
docker compose exec redis redis-cli --scan --pattern "ledger:v1:bal:*" | Select-Object -First 20
```
Host-side clients (the jar, the worker, the bench) reach Compose's Postgres, Kafka and Redis on `127.0.0.1`, never
`localhost`: on Windows `localhost` resolves to `::1` first, and a refused `::1` connection takes about 2 s, which
outlasts redis-py's 200 ms connect timeout. Compose's Kafka host listener is advertised as `127.0.0.1:9092` (D-154).

Dev broker topic check:
```powershell
# After changing Kafka settings in Compose (or before the relay first runs against the dev broker)
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic ledger.payments.v1
#   "does not exist"   → fine: the relay creates it with 3 partitions on its first tick (D-080)
#   PartitionCount: 1  → docker compose down -v (wipes Postgres and Kafka together, D-028)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic ledger.payments.dlq.v1
#   expect PartitionCount: 1 (or "does not exist" before the relay's first tick)
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name ledger.payments.dlq.v1
#   expect retention.ms=-1; anything else: the relay logs ERROR once and never alters it — fix by hand or docker compose down -v (D-028)
# Optional: confirm auto-create is off (broker id per KAFKA_NODE_ID, usually 1)
docker compose exec kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all | Select-String "auto.create.topics.enable"
```

Leaked test containers (BUG-010):
```powershell
docker ps -a --filter "label=org.testcontainers=true" --format "{{.ID}}  {{.Image}}  {{.Status}}  {{.CreatedAt}}"
# save logs before removing anything that isn't from a run in progress: docker logs -t <id> > <file>
```
