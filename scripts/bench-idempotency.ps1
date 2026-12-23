<#
.SYNOPSIS
Idempotency fast-path hit rate under replay load (M6 T15, D-174; docs/observability/measurements.md). Harness only: no
numbers live here. Not run in CI.

.DESCRIPTION
Run on a wiped stack built at HEAD (docker compose down -v, scripts\compose-build.ps1 from a clean tree, docker compose
up -d --wait). Refuses to start unless the working tree is clean and ledger-api's ledger_build_info version is HEAD's
12-hex sha (D-167). k6 (grafana/k6:2.3.0, D-146; verified with k6 version) runs as a container on the Compose network
against ledger-api:8080, so no measured request crosses Docker Desktop's port forwarding (PR #87).

Per run, in this order:
  1. a new API key (only its SHA-256 reaches Compose; the key reaches only k6, through the environment, and is never
     printed or written); ledger-api recreated with it, healthy, and scraped at least once as the new process;
  2. warm-up, unmeasured: read PLATFORM_FEES's balance until X-Cache is hit or miss (the API's Redis gateway answers;
     bench-cache's BUG-017 method; balance reads don't touch the idempotency counters), then k6 MODE=seed: two
     CUSTOMER accounts per VU, each funded with one keyed deposit;
  3. 10 s idle, so a scrape sees the counters flat; t_start = Prometheus time(); k6 MODE=measure (-Vus x
     -DurationSeconds, -ReplayPercent replays of each VU's own completed keys, the rest fresh keys; transfers between
     the VU's own two accounts); t_end = time() when k6 exits;
  4. once a scrape after t_end exists: published hits = the exact difference of
     ledger_idempotency_cache_read_total{result="hit"} between the last scrape before t_start and the first after
     t_end, with process_start_time_seconds{job="ledger-api"} unchanged across them (no restart); the same exact
     differences for miss, bypass, mismatch and unparseable, and for the populate counter (information); the
     templates idempotency_hits and idempotency_other_results as one instant query at t_end with W = the phase in
     whole seconds, reported beside them. Hit rate = exact hits / k6's replays_sent.
Validity: k6 exit 0 (every request got its expected status, every replay matched its original's status, body,
Content-Type and Location, no request without a response); mismatch and unparseable 0; no restart in the phase.
A replay that differs, or a mismatch or unparseable read, is a defect (D-016): the runner stops. Flags, reported but
not invalidating: bypass > 0 (D-150); exact vs template hits more than 2% apart (the run isn't published, D-174);
Redis evicted_keys changed. Also reported: exact reads (all results) against k6's fresh + replays.
Raw outputs go to <OutputDir>\run-<n>\ (default docs\load-tests\raw\m6). Committed: k6-summary.json, prom.json,
env.json, validity.json, redis-info-*.txt; .gitignore keeps out the k6 logs and accounts.json.

.EXAMPLE
.\scripts\bench-idempotency.ps1
.\scripts\bench-idempotency.ps1 -Runs 1 -Vus 2 -DurationSeconds 20 -OutputDir "$env:TEMP\t15-smoke"    # a smoke, outside the repo
#>
param(
    [int] $Runs = 3,
    [int] $Vus = 8,
    [int] $DurationSeconds = 180,
    [int] $ReplayPercent = 50,
    [int] $Seed = 42,
    [string] $StartBalance = "1000000.00",
    [string] $OutputDir = "docs\load-tests\raw\m6"
)
$ErrorActionPreference = "Stop"
$SmokeName = "bench-idempotency"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Prometheus = "http://127.0.0.1:9090"
$K6Image = "grafana/k6:2.3.0"
$Utf8 = New-Object System.Text.UTF8Encoding $false
$Inv = [Globalization.CultureInfo]::InvariantCulture
$Results = @("hit", "miss", "bypass", "mismatch", "unparseable")
$GapLimit = 0.02

# --- Prometheus ---------------------------------------------------------------------------------------------------
function Get-PromNow {
    $r = Invoke-RestMethod -TimeoutSec 15 ($Prometheus + "/api/v1/query?query=time()")
    return [double]$r.data.result[1]
}

function Invoke-PromAt([string] $promql, [double] $at) {
    $uri = "{0}/api/v1/query?query={1}&time={2}" -f $Prometheus, [uri]::EscapeDataString($promql), $at.ToString("F3", $Inv)
    $r = Invoke-RestMethod -TimeoutSec 30 $uri
    if ($r.status -ne "success") { throw "query failed: $promql" }
    return [pscustomobject]@{ Query = $promql; Time = $at; Result = @($r.data.result)
        Infos = $(if ($r.infos) { @($r.infos) } else { @() }); Warnings = $(if ($r.warnings) { @($r.warnings) } else { @() }) }
}

# Raw samples of $selector from $from to now: one entry per series, Metric plus its samples as objects (T, V), sorted.
function Get-Samples([string] $selector, [double] $from) {
    $now = Get-PromNow
    $range = [int][Math]::Ceiling($now - $from) + 1
    $q = Invoke-PromAt ("{0}[{1}s]" -f $selector, $range) $now
    $out = @()
    foreach ($series in $q.Result) {
        $vals = @($series.values | ForEach-Object { [pscustomobject]@{ T = [double]$_[0]; V = [double]$_[1] } } | Sort-Object T)
        $out += [pscustomobject]@{ Metric = $series.metric; Values = $vals }
    }
    return $out
}

# The last sample before $tStart and the first after $tEnd of one series.
function Get-Bracket($series, [double] $tStart, [double] $tEnd) {
    $before = $null
    $after = $null
    foreach ($v in $series.Values) {
        if ($v.T -lt $tStart) { $before = $v }
        if ($v.T -gt $tEnd -and $null -eq $after) { $after = $v }
    }
    if ($null -eq $before -or $null -eq $after) { throw "no scrape brackets the phase for $($series.Metric | ConvertTo-Json -Compress)" }
    return [ordered]@{ before = [ordered]@{ ts = $before.T; value = $before.V }; after = [ordered]@{ ts = $after.T; value = $after.V }; diff = $after.V - $before.V }
}

# Exact differences per result label (summed over instances) of a counter family across the phase.
function Get-ExactByResult([string] $family, [double] $tStart, [double] $tEnd) {
    $out = [ordered]@{}
    foreach ($s in (Get-Samples $family ($tStart - 30))) {
        $b = Get-Bracket $s $tStart $tEnd
        $result = [string]$s.Metric.result
        if (-not $out.Contains($result)) { $out[$result] = [ordered]@{ diff = 0.0; series = @() } }
        $out[$result].diff += $b.diff
        $out[$result].series += [ordered]@{ instance = [string]$s.Metric.instance; before = $b.before; after = $b.after; diff = $b.diff }
    }
    return $out
}

function Format-Ts([double] $ts) {
    return [DateTimeOffset]::FromUnixTimeMilliseconds([long][Math]::Round($ts * 1000)).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
}

# --- stack --------------------------------------------------------------------------------------------------------
function Get-Environment {
    $cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
    $os = Get-CimInstance Win32_OperatingSystem
    $docker = ((Invoke-Native "docker info" "docker" @("info", "--format", "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}}")).Output -join " ").Trim()
    $parts = $docker -split " "
    return [ordered]@{
        commit = ((Invoke-Native "git rev-parse" "git" @("-C", $Root, "rev-parse", "HEAD")).Output -join "").Trim()
        k6 = ((Invoke-Native "k6 version" "docker" @("run", "--rm", $K6Image, "version")).Output -join " ").Trim()
        cpu = $cpu.Name.Trim()
        logical_cpus = $cpu.NumberOfLogicalProcessors
        ram_gb = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
        os = $os.Caption + " " + $os.Version
        docker_desktop = [ordered]@{ cpus = $parts[0]; memory_bytes = $parts[1]; server = $parts[2] }
    }
}

function Get-HostLoad {
    $os = Get-CimInstance Win32_OperatingSystem
    $load = @(Get-CimInstance Win32_Processor | ForEach-Object { $_.LoadPercentage } | Where-Object { $null -ne $_ })
    return [ordered]@{
        free_memory_gb = [math]::Round($os.FreePhysicalMemory / 1MB, 1)
        cpu_load_percent = $(if ($load.Count) { [math]::Round(($load | Measure-Object -Average).Average, 0) } else { $null })
    }
}

function Get-RedisInfo([string] $path) {
    $text = (Compose "redis INFO stats" @("exec", "-T", "redis", "redis-cli", "INFO", "stats")).Output -join "`n"
    [IO.File]::WriteAllText($path, $text + "`n", $Utf8)
    if ($text -match "evicted_keys:(\d+)") { return [long]$Matches[1] }
    throw "no evicted_keys in redis INFO stats"
}

# BUG-017's warm-up (bench-cache): the API opens its Redis connection lazily, and a slow first connect bypasses Redis
# for 1 s. Read PLATFORM_FEES's balance (seeded by V4; k6 never touches it) until X-Cache is hit or miss, bounded.
function Find-WarmAccount([string] $key) {
    foreach ($id in 1..10) {
        try { if ((Invoke-Api "GET" "/v1/accounts/$id" $null $key).type -eq "PLATFORM_FEES") { return $id } } catch { }
    }
    throw "no PLATFORM_FEES account among ids 1-10 (V4 seeds it)"
}

function Wait-GatewayWarm([string] $key, [long] $accountId, [int] $timeoutSeconds = 20) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $attempts = 0
    $last = "(no response)"
    while ($clock.Elapsed.TotalSeconds -lt $timeoutSeconds) {
        $attempts++
        try {
            $r = Invoke-WebRequest -Uri "http://127.0.0.1:8080/v1/accounts/$accountId/balance" -Headers @{ "X-Api-Key" = $key } -UseBasicParsing -TimeoutSec 5
            $last = [string]$r.Headers["X-Cache"]
            if ($last -eq "hit" -or $last -eq "miss") {
                return [ordered]@{ account_id = $accountId; x_cache = $last; reads = $attempts; ms = [long]$clock.ElapsedMilliseconds }
            }
        }
        catch { $last = $_.Exception.Message }
        Start-Sleep -Milliseconds 250
    }
    throw "the API's Redis gateway didn't answer from Redis within $timeoutSeconds s ($attempts reads; last X-Cache: $last)"
}

# One k6 container on the Compose network. API_KEY is passed by name, so its value never appears on a command line.
function Invoke-K6([string] $mode, [string] $runId, [string] $dir, [string] $network, [string] $log) {
    $arguments = @("run", "--rm", "--network", $network,
        "-v", ("{0}:/scripts:ro" -f (Join-Path $Root "infra\k6")), "-v", ("{0}:/out" -f $dir),
        "-e", "API_KEY", "-e", "MODE=$mode", "-e", "BASE_URL=http://ledger-api:8080", "-e", "OUT_DIR=/out",
        "-e", "VUS=$Vus", "-e", "DURATION=${DurationSeconds}s", "-e", "SEED=$Seed", "-e", "RUN_ID=$runId",
        "-e", "REPLAY_PERCENT=$ReplayPercent", "-e", "START_BALANCE=$StartBalance",
        $K6Image, "run", "--quiet", "/scripts/idempotency-replay.js")
    $r = Invoke-Native "k6 $mode" "docker" $arguments -AllowFailure
    [IO.File]::WriteAllText((Join-Path $dir $log), (($r.Output -join "`n") + "`n"), $Utf8)
    $line = @($r.Output | Where-Object { $_ -match '^T15 ' }) | Select-Object -Last 1
    Log ("k6 {0}: exit {1}; {2}" -f $mode, $r.Code, $line)
    return $r.Code
}

function Get-Count($summary, [string] $metric) {
    $m = $summary.metrics.$metric
    if ($null -eq $m) { return 0 }
    return [long]$m.values.count
}

function Write-Json([string] $path, $value) {
    [IO.File]::WriteAllText($path, (($value | ConvertTo-Json -Depth 12) + "`n"), $Utf8)
}

# --- one run ------------------------------------------------------------------------------------------------------
function Invoke-Run([int] $n, [string] $outRoot, [string] $network, $environment) {
    $dir = Join-Path $outRoot "run-$n"
    New-Item -ItemType Directory -Force $dir | Out-Null
    $runId = "{0}-r{1}" -f (Get-Date).ToUniversalTime().ToString("yyyyMMddHHmmss"), $n
    $label = "run-$n"
    Log "=== $label (keys t15-$runId-*) ==="

    $apiKey = New-ApiKey
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $apiKey.Hash, "Process")
    $recreatedAt = Get-PromNow
    Compose "recreate ledger-api" @("up", "-d", "--force-recreate", "--no-deps", "ledger-api") | Out-Null
    Wait-Healthy "ledger-api" 240
    Wait-Until "a scrape of the new ledger-api process" 60 {
        @(Get-Samples 'process_start_time_seconds{job="ledger-api"}' $recreatedAt | Where-Object { @($_.Values | Where-Object { $_.V -ge $recreatedAt - 1 }).Count -gt 0 }).Count -gt 0
    } | Out-Null

    $warmAccount = Find-WarmAccount $apiKey.Key
    $warm = Wait-GatewayWarm $apiKey.Key $warmAccount
    Log ("gateway warm: X-Cache {0} after {1} reads, {2} ms" -f $warm.x_cache, $warm.reads, $warm.ms)
    $evictedBefore = Get-RedisInfo (Join-Path $dir "redis-info-before.txt")

    [Environment]::SetEnvironmentVariable("API_KEY", $apiKey.Key, "Process")
    try {
        $seedCode = Invoke-K6 "seed" $runId $dir $network "k6-seed.log"
        $accounts = $null
        if (Test-Path (Join-Path $dir "accounts.json")) { $accounts = Get-Content -Raw (Join-Path $dir "accounts.json") | ConvertFrom-Json }
        $seeded = @($accounts.accounts).Count
        Check "${label}: seed run" ($seedCode -eq 0 -and $seeded -eq $Vus) ("k6 exit {0}; accounts for {1} of {2} VUs" -f $seedCode, $seeded, $Vus)
        if ($seedCode -ne 0 -or $seeded -ne $Vus) { throw "the seed run failed" }
        Start-Sleep -Seconds 10
        $load = Get-HostLoad
        $tStart = Get-PromNow
        Log ("t_start {0} (Prometheus time()); host free memory {1} GB, CPU {2}%" -f (Format-Ts $tStart), $load.free_memory_gb, $load.cpu_load_percent)
        $k6Code = Invoke-K6 "measure" $runId $dir $network "k6.txt"
        $tEnd = Get-PromNow
    }
    finally { [Environment]::SetEnvironmentVariable("API_KEY", $null, "Process") }
    $W = [int][Math]::Round($tEnd - $tStart)
    Log ("t_end {0}; W = {1}s" -f (Format-Ts $tEnd), $W)

    Start-Sleep -Seconds 5
    Wait-Until "a scrape after t_end" 60 {
        @(Get-Samples 'ledger_idempotency_cache_read_total{result="hit"}' $tEnd | Where-Object { @($_.Values | Where-Object { $_.T -gt $tEnd }).Count -gt 0 }).Count -gt 0
    } | Out-Null
    $evictedAfter = Get-RedisInfo (Join-Path $dir "redis-info-after.txt")

    $summary = Get-Content -Raw (Join-Path $dir "k6-summary.json") | ConvertFrom-Json
    $k6 = [ordered]@{}
    foreach ($m in @("fresh_keys_sent", "replays_sent", "replay_differs", "replay_differs_status", "replay_differs_body",
            "replay_differs_content_type", "replay_differs_location", "unexpected_status", "no_response")) { $k6[$m] = Get-Count $summary $m }
    $k6["http_reqs"] = Get-Count $summary "http_reqs"
    $k6["http_req_rate"] = [math]::Round([double]$summary.metrics.http_reqs.values.rate, 2)

    # Exact differences across the phase, after checking for a restart.
    $starts = @(Get-Samples 'process_start_time_seconds{job="ledger-api"}' ($tStart - 30))
    $restart = [ordered]@{ series = $starts.Count; values = @() }
    $restartFree = $starts.Count -gt 0
    foreach ($s in $starts) {
        $b = Get-Bracket $s $tStart $tEnd
        $inside = @($s.Values | Where-Object { $_.T -ge $b.before.ts -and $_.T -le $b.after.ts } | ForEach-Object { $_.V } | Sort-Object -Unique)
        $restart.values += [ordered]@{ instance = [string]$s.Metric.instance; before = $b.before; after = $b.after; distinct_values = $inside }
        if ($inside.Count -ne 1) { $restartFree = $false }
    }
    $reads = Get-ExactByResult "ledger_idempotency_cache_read_total" $tStart $tEnd
    $populates = Get-ExactByResult "ledger_idempotency_cache_populate_total" $tStart $tEnd
    $exact = [ordered]@{}
    foreach ($res in $Results) { $exact[$res] = $(if ($reads.Contains($res)) { [long][Math]::Round($reads[$res].diff) } else { $null }) }
    $populateExact = [ordered]@{}
    foreach ($k in $populates.Keys) { $populateExact[$k] = [long][Math]::Round($populates[$k].diff) }

    # The templates, as one instant query at t_end (measurements.md), reported beside the exact figures.
    $tHits = Invoke-PromAt ('sum(increase(ledger_idempotency_cache_read_total{result="hit"}[' + $W + 's]))') $tEnd
    $tOther = Invoke-PromAt ('sum by (result) (increase(ledger_idempotency_cache_read_total{result=~"miss|bypass|mismatch|unparseable"}[' + $W + 's]))') $tEnd
    $templateHits = $(if ($tHits.Result.Count) { [double]$tHits.Result[0].value[1] } else { $null })
    $templateOther = [ordered]@{}
    foreach ($r in $tOther.Result) { $templateOther[[string]$r.metric.result] = [double]$r.value[1] }

    $hits = $exact["hit"]
    $replays = $k6["replays_sent"]
    $hitRate = $(if ($replays -gt 0) { [double]$hits / $replays } else { $null })
    $gap = $(if ($hits -gt 0 -and $null -ne $templateHits) { [Math]::Abs($templateHits - $hits) / $hits } else { $null })
    $readsTotal = ($Results | ForEach-Object { [long]$exact[$_] } | Measure-Object -Sum).Sum
    $requests = $k6["fresh_keys_sent"] + $k6["replays_sent"]

    Check "${label}: k6 exit 0 (expected statuses; replays match status, body, Content-Type, Location; all answered)" ($k6Code -eq 0) ("exit {0}; replay_differs {1} (status {2}, body {3}, Content-Type {4}, Location {5}); unexpected_status {6}; no_response {7}" -f $k6Code, $k6.replay_differs, $k6.replay_differs_status, $k6.replay_differs_body, $k6.replay_differs_content_type, $k6.replay_differs_location, $k6.unexpected_status, $k6.no_response)
    Check "${label}: replays sent" ($replays -gt 0) ("replays_sent {0}; fresh_keys_sent {1}" -f $replays, $k6.fresh_keys_sent)
    Check "${label}: no ledger-api restart in the phase" $restartFree ("process_start_time_seconds constant from {0} to {1} ({2} series)" -f $(if ($starts.Count) { Format-Ts $restart.values[0].before.ts } else { "?" }), $(if ($starts.Count) { Format-Ts $restart.values[0].after.ts } else { "?" }), $starts.Count)
    Check "${label}: mismatch and unparseable 0" ($exact.mismatch -eq 0 -and $exact.unparseable -eq 0) ("mismatch {0}, unparseable {1} (exact)" -f $exact.mismatch, $exact.unparseable)
    Check "${label}: exact and template hits within 2%" ($null -ne $gap -and $gap -le $GapLimit) ("exact {0}, template {1:F1}, gap {2}" -f $hits, $templateHits, $(if ($null -ne $gap) { "{0:P2}" -f $gap } else { "n/a" }))
    $flags = @()
    if ($exact.bypass -gt 0) { $flags += "bypass $($exact.bypass)" }
    if ($null -eq $gap -or $gap -gt $GapLimit) { $flags += "exact/template gap above 2%: not published" }
    if ($evictedAfter -ne $evictedBefore) { $flags += "redis evicted_keys +$($evictedAfter - $evictedBefore)" }
    Log ("{0}: hit rate {1} = {2} hits / {3} replays; miss {4}, bypass {5}, mismatch {6}, unparseable {7}; reads {8} vs requests {9}; flags: {10}" -f $label, $(if ($null -ne $hitRate) { "{0:P2}" -f $hitRate } else { "n/a" }), $hits, $replays, $exact.miss, $exact.bypass, $exact.mismatch, $exact.unparseable, $readsTotal, $requests, $(if ($flags.Count) { $flags -join "; " } else { "none" }))

    Write-Json (Join-Path $dir "prom.json") ([ordered]@{
        t_start = $tStart; t_end = $tEnd; t_start_utc = (Format-Ts $tStart); t_end_utc = (Format-Ts $tEnd); W_seconds = $W
        exact = [ordered]@{ reads = $reads; populates = $populates; process_start = $restart }
        templates = @(
            [ordered]@{ name = "idempotency_hits"; query = $tHits.Query; time = $tHits.Time; result = $tHits.Result; infos = $tHits.Infos; warnings = $tHits.Warnings },
            [ordered]@{ name = "idempotency_other_results"; query = $tOther.Query; time = $tOther.Time; result = $tOther.Result; infos = $tOther.Infos; warnings = $tOther.Warnings })
    })
    $validity = [ordered]@{
        run = $label; run_id = $runId; valid = ($k6Code -eq 0 -and $replays -gt 0 -and $restartFree -and $exact.mismatch -eq 0 -and $exact.unparseable -eq 0)
        publishable = ($k6Code -eq 0 -and $replays -gt 0 -and $restartFree -and $exact.mismatch -eq 0 -and $exact.unparseable -eq 0 -and $null -ne $gap -and $gap -le $GapLimit)
        hit_rate = $hitRate; hits_exact = $hits; hits_template = $templateHits; gap = $gap
        reads_exact = $exact; reads_template = [ordered]@{ hit = $templateHits; other = $templateOther }; populates_exact = $populateExact
        k6 = $k6; k6_exit = $k6Code; reads_exact_total = $readsTotal; requests_k6 = $requests
        restart_free = $restartFree; redis_evicted_keys = [ordered]@{ before = $evictedBefore; after = $evictedAfter }
        flags = $flags
    }
    Write-Json (Join-Path $dir "validity.json") $validity
    Write-Json (Join-Path $dir "env.json") ([ordered]@{
        environment = $environment; run_id = $runId; network = $network
        parameters = [ordered]@{ vus = $Vus; duration_seconds = $DurationSeconds; replay_percent = $ReplayPercent; seed = $Seed; start_balance = $StartBalance }
        warm_up = $warm; host_load_at_t_start = $load
    })
    $defect = ($k6.replay_differs -gt 0 -or $exact.mismatch -gt 0 -or $exact.unparseable -gt 0)
    return [pscustomobject]@{ Label = $label; Validity = $validity; Defect = $defect }
}

# --- main ---------------------------------------------------------------------------------------------------------
Push-Location $Root
$savedHash = [Environment]::GetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", "Process")
$runsDone = @()
try {
    $dirty = @((Invoke-Native "git status" "git" @("status", "--porcelain")).Output | Where-Object { $_ })
    if ($dirty.Count -gt 0) { throw "the working tree isn't clean ($($dirty.Count) entries): the run must be traceable to HEAD" }
    $sha = ((Invoke-Native "git rev-parse" "git" @("rev-parse", "HEAD")).Output -join "").Trim().Substring(0, 12)
    $running = (Compose "list running services" @("ps", "--status", "running", "--services")).Output | ForEach-Object { $_.Trim() }
    foreach ($service in @("postgres", "redis", "kafka", "ledger-api", "prometheus")) {
        if ($running -notcontains $service) { throw "$service isn't running" }
    }
    $versions = @(Invoke-PromQuery $Prometheus 'ledger_build_info{job="ledger-api"}' | ForEach-Object { $_.metric.version } | Sort-Object -Unique)
    Check "ledger-api built at HEAD" ($versions.Count -eq 1 -and $versions[0] -eq $sha) ("ledger_build_info version {0}; HEAD {1}" -f ($versions -join ","), $sha)
    if (-not ($versions.Count -eq 1 -and $versions[0] -eq $sha)) { throw "rebuild with scripts\compose-build.ps1 from a clean tree at HEAD" }
    $network = ((Invoke-Native "ledger-api's network" "docker" @("inspect", "--format", "{{range `$k, `$v := .NetworkSettings.Networks}}{{`$k}} {{end}}", (ContainerId "ledger-api"))).Output -join " ").Trim().Split(" ")[0]
    $outRoot = $(if ([IO.Path]::IsPathRooted($OutputDir)) { $OutputDir } else { Join-Path $Root $OutputDir })
    foreach ($n in 1..$Runs) {
        $d = Join-Path $outRoot "run-$n"
        if ((Test-Path $d) -and @(Get-ChildItem $d).Count -gt 0) { throw "$d isn't empty; move earlier outputs away first" }
    }
    $environment = Get-Environment
    Log ("commit {0}; {1}; {2}, {3} logical CPUs, {4} GB; {5}; Docker Desktop {6} CPUs, {7:F1} GB; network {8}" -f $environment.commit.Substring(0, 12), $environment.k6, $environment.cpu, $environment.logical_cpus, $environment.ram_gb, $environment.os, $environment.docker_desktop.cpus, ([double]$environment.docker_desktop.memory_bytes / 1GB), $network)
    Log ("parameters: {0} runs, {1} VUs x {2} s, replay share {3}%, seed {4}" -f $Runs, $Vus, $DurationSeconds, $ReplayPercent, $Seed)
    foreach ($n in 1..$Runs) {
        $r = Invoke-Run $n $outRoot $network $environment
        $runsDone += $r
        if ($r.Defect) { Log "stopping: $($r.Label) shows a replay that differs or a mismatch/unparseable read, a defect to log (D-016)"; break }
    }
}
catch {
    Check "bench-idempotency" $false $_.Exception.Message
}
finally {
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $savedHash, "Process")
    [Environment]::SetEnvironmentVariable("API_KEY", $null, "Process")
    Pop-Location
}
if ($runsDone.Count) {
    Write-Host ""
    $runsDone | ForEach-Object {
        $v = $_.Validity
        "{0}: hit rate {1}; hits {2}; replays {3}; fresh {4}; miss {5}; bypass {6}; mismatch {7}; unparseable {8}; {9} req/s; valid {10}; publishable {11}; flags: {12}" -f $_.Label,
            $(if ($null -ne $v.hit_rate) { "{0:P2}" -f $v.hit_rate } else { "n/a" }), $v.hits_exact, $v.k6.replays_sent, $v.k6.fresh_keys_sent, $v.reads_exact.miss, $v.reads_exact.bypass,
            $v.reads_exact.mismatch, $v.reads_exact.unparseable, $v.k6.http_req_rate, $v.valid, $v.publishable, $(if ($v.flags.Count) { $v.flags -join "; " } else { "none" })
    } | Write-Host
}
exit (Write-Summary "; the stack is left up")
