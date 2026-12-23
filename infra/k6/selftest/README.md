# Cache benchmark self-test

`stub_api.py` (Python standard library only) serves the API surface `infra/k6/cache-benchmark.js` uses, with exact
balances: an instrument check for the workload and the stale judge, never a result (D-146). From the repo root:

```powershell
# exact: every read correct -> 0 stale reads, k6 exit 0
$env:MODE = "exact"; $stub = Start-Process python -ArgumentList "infra\k6\selftest\stub_api.py","18080" -PassThru -NoNewWindow; Remove-Item Env:MODE
docker run --rm -v "${PWD}\infra\k6:/scripts:ro" -e API_KEY=stub-key -e BASE_URL=http://host.docker.internal:18080 -e VUS=2 -e DURATION=15s grafana/k6:2.3.0 run /scripts/cache-benchmark.js; "k6 exit $LASTEXITCODE"
taskkill /F /T /PID $stub.Id

# stale (its own port, so it never races the exact stub's shutdown): every 7th balance read served 0.01 high ->
# stale hits, misses and bypasses counted, thresholds fail, k6 exit 99
$env:MODE = "stale"; $stub = Start-Process python -ArgumentList "infra\k6\selftest\stub_api.py","18081" -PassThru -NoNewWindow; Remove-Item Env:MODE
docker run --rm -v "${PWD}\infra\k6:/scripts:ro" -e API_KEY=stub-key -e BASE_URL=http://host.docker.internal:18081 -e VUS=2 -e DURATION=15s grafana/k6:2.3.0 run /scripts/cache-benchmark.js; "k6 exit $LASTEXITCODE"
taskkill /F /T /PID $stub.Id
```

The summary export's breakdown (BUG-018): judged reads by `X-Cache` (the judged-only hit rate's parts) and judged reads
and stale hits by account role, read with `Get-JudgedBreakdown` as the runner does. The regression test starts the stub
in stale mode itself (port 18082), runs k6 with `--summary-export` and checks that the parts are there and add up:

```powershell
powershell -NoProfile -File scripts\tests\bench-summary.test.ps1
```

The stub advances its stale counter (every 7th balance read) and its `X-Cache` cycle in lockstep, so stale reads come
in the order hit, miss, bypass, and which role a stale hit lands on depends on how the VUs' reads interleave. A short
run can show no merchant stale hits (one SEED=42 run gave 0, another 4). The test checks that the parts add up, not a
role's count.

A judged read that gets no response (k6 status 0, e.g. `dial: i/o timeout` against this single-process stub) counts as
`judged_incomplete`; against the real stack that makes a run invalid (§8.5), and it is rerun.

# Idempotency replay self-test

`idempotency_stub.py` (Python standard library only) serves the API surface `infra/k6/idempotency-replay.js` uses
(accounts, keyed deposits and transfers, with stored responses returned unchanged on a replay): an instrument check for
the replay comparison, never a result (D-174). Each mode runs the seed run, then a 15 s measure run, from the repo root:

```powershell
# exact: every replay identical -> replay_differs 0, k6 exit 0
# differs: replays altered on four cadences (body every 7th, Content-Type every 11th, a Location header every 13th,
# status 200 every 17th) -> each replay_differs_* counter counts, thresholds fail, k6 exit 99
foreach ($m in @(@{ Mode = "exact"; Port = 18094 }, @{ Mode = "differs"; Port = 18095 })) {
    $out = Join-Path $env:TEMP "t15-selftest-$($m.Mode)"; New-Item -ItemType Directory -Force $out | Out-Null
    $env:MODE = $m.Mode; $stub = Start-Process python -ArgumentList "infra\k6\selftest\idempotency_stub.py",$m.Port -PassThru -NoNewWindow; Remove-Item Env:MODE
    Start-Sleep -Seconds 1
    $run = @("run", "--rm", "-v", "${PWD}\infra\k6:/scripts:ro", "-v", "${out}:/out", "-e", "API_KEY=stub-key", "-e", "BASE_URL=http://host.docker.internal:$($m.Port)", "-e", "VUS=2", "-e", "RUN_ID=selftest")
    docker @($run + @("-e", "MODE=seed", "grafana/k6:2.3.0", "run", "--quiet", "/scripts/idempotency-replay.js")); "seed exit $LASTEXITCODE"
    docker @($run + @("-e", "MODE=measure", "-e", "DURATION=15s", "grafana/k6:2.3.0", "run", "--quiet", "/scripts/idempotency-replay.js")); "$($m.Mode): k6 exit $LASTEXITCODE"
    taskkill /F /T /PID $stub.Id
}
```

The stub speaks HTTP/1.1 with keep-alive, so each VU keeps one connection through Docker Desktop's forwarding; over
HTTP/1.0 every request opened a new connection and a few stalled (`dial: i/o timeout`, PR #87), failing the exact run
on `no_response`.
