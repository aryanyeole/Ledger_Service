<#
.SYNOPSIS
Alert drills on the Compose stack (D-186, D-171, D-022): each injects a fault, checks that its alerts fire within the
worst-case bound docs/observability/alerts.md documents plus a 10 s margin, and checks recovery. Not run in CI.

.DESCRIPTION
Run on a wiped stack (docker compose down -v, scripts\compose-build.ps1 from a clean tree, docker compose up -d --wait).
Once per invocation: generates a per-run API key (only its SHA-256 reaches Compose, as LEDGER_DEV_API_KEY_SHA256 in this
process's environment; the key is never printed) and recreates ledger-api with it. Then runs each named scenario in
order. Before every scenario: a quiet-wait until /api/v1/alerts lists nothing, firing or pending (at most
-QuietWaitMinutes).

Every time is on Prometheus's clock (D-171): the injection time is time() queried just before injecting; a firing time
is the first raw sample of ALERTS{alertname=...,alertstate="firing"} after it; a resolution time is the last such
sample. Each drill has an expected set (must fire, each checked against its own bound from its own start point t0)
and an allowed set (may fire). While every expected alert fires, it saves /api/v1/alerts (docs\evidence\
m6-drill-<scenario>-alerts.json) and a dashboard screenshot (docs\evidence\m6-drill-<scenario>.png). After recovery,
one range query over the drill window fails on any other firing alert, and on LedgerDrift in the three chaos drills.
Each scenario rewrites its own section of docs\observability\drills-m6.md. The times are instrument checks, not
measurements (D-015).

Scenarios:
  baseline        warm-up burst the SLOs don't count (POST /v1/accounts, balance reads, rejected writes with
                  excluded statuses), then a workload with the worker running; 2 minutes later nothing may fire. An
                  SLO burn from that workload is recorded and waited out, then re-checked; any other alert fails.
  drift           UPDATE one account's balance as settlement_worker without an entry (D-117); LedgerDrift; reverse it.
  dead-letter     one non-JSON record produced to ledger.payments.v1; DeadLetterProduced until its 5 m term ends.
  worker-down     docker compose kill settlement-worker, 5 payments; SettlementWorkerDown, ReconciliationStale,
                  SettlementLagNotDraining (chaos #1).
  outbox-age      docker compose stop kafka, 5 payments; OutboxBacklogOld (chaos #3).
  hikari-pending  a psql session holds FOR UPDATE on one account while scripts\drill_load.py runs 3 x the pool size
                  of concurrent transfers on it; HikariPendingConnections and the write_availability fast burn
                  (chaos #2).
Exit 0 when every check passed; 1 otherwise, and it stops at the first failed scenario.

-Reevaluate hikari-pending -InjectedAt <ISO time> -RecoveredAt <ISO time> re-evaluates a finished hikari-pending run
from Prometheus's retained data instead of running a drill: the t0s, first and last firing samples and window checks
are recomputed over the run's window and its section is rewritten. What only the live run could observe (its notes,
the pg_blocking_pids and evidence-saved checks, the capture time) is carried over from the section, marked (live run);
the alerts JSON and the screenshot are the run's own files. It doesn't touch the stack.

.EXAMPLE
.\scripts\drill-alert.ps1 -Scenario baseline,drift,dead-letter,worker-down,outbox-age,hikari-pending
.\scripts\drill-alert.ps1 -Scenario drift
.\scripts\drill-alert.ps1 -Reevaluate hikari-pending -InjectedAt 2026-12-22T17:33:02.256Z -RecoveredAt 2026-12-22T17:34:04.487Z
#>
param(
    [string[]] $Scenario,
    [int] $QuietWaitMinutes = 40,
    [double] $Margin = 10,
    [string] $Reevaluate,
    [string] $InjectedAt,
    [string] $RecoveredAt
)
if ([bool]$Scenario -eq [bool]$Reevaluate) { throw "give either -Scenario or -Reevaluate" }
if ($Reevaluate -and -not ($InjectedAt -and $RecoveredAt)) { throw "-Reevaluate needs -InjectedAt and -RecoveredAt" }
$ErrorActionPreference = "Stop"
$SmokeName = "drill-alert"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Prometheus = "http://127.0.0.1:9090"
$ApiBase = "http://127.0.0.1:8080"
$Doc = Join-Path $Root "docs\observability\drills-m6.md"
$Evidence = "docs\evidence"
$KafkaInternal = "localhost:29092"
$Topic = "ledger.payments.v1"
$Utf8 = New-Object System.Text.UTF8Encoding $false
$Known = @("baseline", "drift", "dead-letter", "worker-down", "outbox-age", "hikari-pending")
$Scenario = @($Scenario | ForEach-Object { $_ -split "," } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
foreach ($s in $Scenario) { if ($Known -notcontains $s) { throw "unknown scenario '$s' (known: $($Known -join ', '))" } }
$Label = "instrument check, not a measurement"

# --- Prometheus ---------------------------------------------------------------------------------------------------
function Get-PromNow {
    $r = Invoke-RestMethod -TimeoutSec 15 ($Prometheus + "/api/v1/query?query=time()")
    return [double]$r.data.result[1]
}

function Invoke-PromAt([string] $promql, [double] $at) {
    $uri = "{0}/api/v1/query?query={1}&time={2}" -f $Prometheus, [uri]::EscapeDataString($promql), $at.ToString("F3", [Globalization.CultureInfo]::InvariantCulture)
    $r = Invoke-RestMethod -TimeoutSec 30 $uri
    if ($r.status -ne "success") { throw "query failed: $promql" }
    return @($r.data.result)
}

function Get-Scalar([string] $promql) {
    $r = @(Invoke-PromQuery $Prometheus $promql)
    if ($r.Count -eq 0) { return $null }
    return [double]$r[0].value[1]
}

function Get-AlertKey($labels) {
    if ($labels.slo) { return "{0}{{slo={1}}}" -f $labels.alertname, $labels.slo }
    return [string]$labels.alertname
}

function Get-KeySelector([string] $key) {
    if ($key -match '^(\w+)\{slo=(\w+)\}$') { return ('alertname="{0}",slo="{1}"' -f $Matches[1], $Matches[2]) }
    return ('alertname="{0}"' -f $key)
}

function Get-Alerts { return @((Invoke-RestMethod -TimeoutSec 15 ($Prometheus + "/api/v1/alerts")).data.alerts) }

function Get-FiringKeys { return @(Get-Alerts | Where-Object { $_.state -eq "firing" } | ForEach-Object { Get-AlertKey $_.labels } | Sort-Object -Unique) }

# Raw ALERTS firing samples for one key since $since, as timestamps.
function Get-FiringSamples([string] $key, [double] $since) {
    $now = Get-PromNow
    $range = [int][Math]::Ceiling($now - $since) + 5
    $series = Invoke-PromAt ("ALERTS{{{0},alertstate=""firing""}}[{1}s]" -f (Get-KeySelector $key), $range) $now
    $ts = @()
    foreach ($s in $series) { foreach ($v in $s.values) { if ([double]$v[0] -ge $since) { $ts += [double]$v[0] } } }
    return @($ts | Sort-Object)
}

# Every alert that had a firing sample in [from, to], as keys.
function Get-WindowFiringKeys([double] $from, [double] $to) {
    $range = [int][Math]::Ceiling($to - $from) + 1
    $r = Invoke-PromAt ("count by (alertname, slo) (max_over_time(ALERTS{{alertstate=""firing""}}[{0}s]))" -f $range) $to
    return @($r | ForEach-Object { Get-AlertKey $_.metric } | Sort-Object -Unique)
}

# The first time an SLO burn alert's condition held in its recorded series (its t0), from a 1 s query_range.
function Get-SloT0([string] $key, [double] $from, [double] $to) {
    if ($key -notmatch '^(SLOFastBurn|SLOSlowBurn)\{slo=(\w+)\}$') { return $null }
    $slo = $Matches[2]
    $expr = if ($Matches[1] -eq "SLOFastBurn") {
        'slo:burn_rate:rate1h{{slo="{0}"}} > 8.4 and on (slo) slo:burn_rate:rate5m{{slo="{0}"}} > 8.4' -f $slo
    } else {
        'slo:burn_rate:rate6h{{slo="{0}"}} > 2.8 and on (slo) slo:burn_rate:rate30m{{slo="{0}"}} > 2.8' -f $slo
    }
    $inv = [Globalization.CultureInfo]::InvariantCulture
    $uri = "{0}/api/v1/query_range?query={1}&start={2}&end={3}&step=1" -f $Prometheus, [uri]::EscapeDataString($expr), $from.ToString("F3", $inv), $to.ToString("F3", $inv)
    $r = Invoke-RestMethod -TimeoutSec 30 $uri
    $first = @($r.data.result | ForEach-Object { $_.values } | ForEach-Object { [double]$_[0] } | Sort-Object | Select-Object -First 1)
    if ($first.Count -eq 0) { return $null }
    return $first[0]
}

# The first scrape sample with hikaricp_connections_pending > 0 in [from, to] (HikariPendingConnections' t0), from a
# range query evaluated at $to.
function Get-PendingT0([double] $from, [double] $to) {
    $range = [int][Math]::Ceiling($to - $from) + 1
    $series = Invoke-PromAt ("hikaricp_connections_pending[{0}s]" -f $range) $to
    $ts = @()
    foreach ($s in $series) { foreach ($v in $s.values) { if ([double]$v[0] -ge $from -and [double]$v[1] -gt 0) { $ts += [double]$v[0] } } }
    if ($ts.Count -eq 0) { return $null }
    return ($ts | Sort-Object | Select-Object -First 1)
}

# Raw ALERTS firing samples for one key in [from, to], from a range query evaluated at $to.
function Get-FiringSamplesIn([string] $key, [double] $from, [double] $to) {
    $range = [int][Math]::Ceiling($to - $from) + 1
    $series = Invoke-PromAt ("ALERTS{{{0},alertstate=""firing""}}[{1}s]" -f (Get-KeySelector $key), $range) $to
    $ts = @()
    foreach ($s in $series) { foreach ($v in $s.values) { if ([double]$v[0] -ge $from) { $ts += [double]$v[0] } } }
    return @($ts | Sort-Object)
}

function Format-Ts([double] $ts) {
    return [DateTimeOffset]::FromUnixTimeMilliseconds([long][Math]::Round($ts * 1000)).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
}

function Format-Rel([double] $ts, [double] $base) {
    $d = $ts - $base
    return ("{0}{1:F1} s" -f $(if ($d -ge 0) { "+" } else { "" }), $d)
}

# --- quiet-wait ---------------------------------------------------------------------------------------------------
function Wait-Quiet([string] $why, [int] $minutes) {
    $deadline = (Get-Date).AddMinutes($minutes)
    $lastLog = [DateTime]::MinValue
    while ($true) {
        $alerts = @(Get-Alerts)
        if ($alerts.Count -eq 0) { Log "quiet: no alert firing or pending ($why)"; return }
        if ((Get-Date) -gt $deadline) {
            throw ("still alerting after {0} min ({1}): {2}" -f $minutes, $why, (($alerts | ForEach-Object { "{0} {1}" -f (Get-AlertKey $_.labels), $_.state }) -join ", "))
        }
        if (((Get-Date) - $lastLog).TotalSeconds -ge 60) {
            Log ("waiting for quiet ({0}): {1}" -f $why, (($alerts | ForEach-Object { "{0} {1}" -f (Get-AlertKey $_.labels), $_.state }) -join ", "))
            $lastLog = Get-Date
        }
        Start-Sleep -Seconds 5
    }
}

# --- HTTP ---------------------------------------------------------------------------------------------------------
# Status and body without throwing on an HTTP error status (Windows PowerShell 5.1's Invoke-WebRequest throws).
function Invoke-Raw([string] $method, [string] $path, $body) {
    $headers = @{ "X-Api-Key" = $script:apiKey.Key }
    if ($method -eq "POST") { $headers["Idempotency-Key"] = [guid]::NewGuid().ToString() }
    $arguments = @{ Method = $method; Uri = ($ApiBase + $path); Headers = $headers; TimeoutSec = 30; UseBasicParsing = $true }
    if ($null -ne $body) { $arguments["Body"] = ($body | ConvertTo-Json -Compress); $arguments["ContentType"] = "application/json" }
    try { $r = Invoke-WebRequest @arguments; return [int]$r.StatusCode }
    catch [System.Net.WebException] { if ($_.Exception.Response) { return [int]$_.Exception.Response.StatusCode } throw }
}

function New-Account([string] $type) {
    $suffix = [guid]::NewGuid().ToString("N").Substring(0, 8)
    return (Invoke-Api "POST" "/v1/accounts" @{ name = "drill-$($type.ToLower())-$suffix"; type = $type } $script:apiKey.Key).account_id
}

function New-Payments([long] $customer, [long] $merchant, [int] $count, [string] $amount) {
    $ids = @()
    for ($i = 0; $i -lt $count; $i++) {
        $ids += (Invoke-Api "POST" "/v1/payments" @{ customer_account_id = $customer; merchant_account_id = $merchant; amount = $amount } $script:apiKey.Key).payment_id
    }
    return $ids
}

function Wait-Settled([string[]] $payments, [int] $seconds) {
    $script:statuses = @{}
    try {
        Wait-Until "payments SETTLED" $seconds {
            foreach ($p in $payments) { $script:statuses[$p] = (Invoke-Api "GET" "/v1/payments/$p" $null $script:apiKey.Key).status }
            @($script:statuses.Values | Where-Object { $_ -ne "SETTLED" }).Count -eq 0
        } | Out-Null
    } catch { }
    $statuses = $script:statuses
    $bad = @($payments | Where-Object { $statuses[$_] -ne "SETTLED" })
    return [pscustomobject]@{ Ok = ($bad.Count -eq 0); Detail = ("{0} of {1} SETTLED" -f ($payments.Count - $bad.Count), $payments.Count) }
}
$script:statuses = @{}

# --- psql in the postgres container -------------------------------------------------------------------------------
function Get-WorkerPassword {
    if (Test-Path "Env:SETTLEMENT_WORKER_PASSWORD") { return $env:SETTLEMENT_WORKER_PASSWORD }
    $envFile = Join-Path $Root ".env"
    $match = Select-String -Path $envFile -Pattern "^SETTLEMENT_WORKER_PASSWORD=(.+)$" | Select-Object -First 1
    if ($null -eq $match) { throw "SETTLEMENT_WORKER_PASSWORD is in neither the environment nor .env" }
    return $match.Matches[0].Groups[1].Value
}

# Runs SQL from stdin. -AsWorker: as settlement_worker over the container's network address, so scram password auth
# applies (pg_hba trusts loopback only); the password reaches psql as PGPASSWORD through docker's environment
# pass-through, never on a command line. Otherwise: read-only observation as the container's superuser.
function Invoke-Sql([string] $sql, [switch] $AsWorker) {
    if ($AsWorker) {
        $env:PGPASSWORD = Get-WorkerPassword
        $argv = @("compose", "exec", "-T", "-e", "PGPASSWORD", "postgres", "sh", "-c", 'exec psql -X -q -At -v ON_ERROR_STOP=1 -h postgres -U settlement_worker -d $POSTGRES_DB')
    } else {
        $sql = "SET default_transaction_read_only = on;`n" + $sql
        $argv = @("compose", "exec", "-T", "postgres", "sh", "-c", 'exec psql -X -q -At -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB')
    }
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { $out = @($sql | & docker @argv 2>&1 | ForEach-Object { "$_" }); $code = $LASTEXITCODE }
    finally { $ErrorActionPreference = $previous; Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue }
    if ($code -ne 0) { throw "psql failed (exit $code): $(($out | Select-Object -Last 3) -join ' | ')" }
    return @($out | Where-Object { $_.Trim() })
}

function Start-Captured([string] $exe, [string] $arguments, [hashtable] $environment) {
    $psi = New-Object System.Diagnostics.ProcessStartInfo $exe
    $psi.Arguments = $arguments
    $psi.WorkingDirectory = $Root
    $psi.UseShellExecute = $false
    $psi.RedirectStandardInput = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    foreach ($k in $environment.Keys) { $psi.EnvironmentVariables[$k] = $environment[$k] }
    return [System.Diagnostics.Process]::Start($psi)
}

function Read-LineWithin($process, [int] $milliseconds, [string] $what) {
    $task = $process.StandardOutput.ReadLineAsync()
    if (-not $task.Wait($milliseconds)) { throw "no output within $($milliseconds / 1000) s: $what" }
    if ($null -eq $task.Result) { throw "$what ended: $($process.StandardError.ReadToEnd())" }
    return $task.Result
}

# --- the drill engine ---------------------------------------------------------------------------------------------
function New-Expected([string] $key, [double] $bound, [string] $t0Name, [double] $t0Offset, [string] $boundText, [int] $resolveWithin) {
    return @{ Key = $key; Bound = $bound; T0Name = $t0Name; T0Offset = $t0Offset; BoundText = $boundText; ResolveWithin = $resolveWithin;
        T0 = $null; Firing = $null; Resolved = $null; Within = $false; Missed = $false; Extra = 0.0 }
}

# t0 from data: an SLO burn's first 1 s step past its threshold, or HikariPendingConnections' first sample above 0; the
# search ends at the drill window's end in a re-evaluation, otherwise now.
function Get-T0($e, $ctx) {
    $to = if ($ctx.end) { [double]$ctx.end } else { Get-PromNow }
    if ($e.T0Name -eq "slo") { return (Get-SloT0 $e.Key $ctx.inject $to) }
    if ($e.T0Name -eq "pending") { return (Get-PendingT0 $ctx.inject $to) }
    return [double]$ctx[$e.T0Name] + $e.T0Offset
}

# Polls /api/v1/alerts every second until each expected alert fires or passes its deadline. An alert whose t0 isn't
# known in advance (an SLO burn) waits up to $sloWait s after the injection; HikariPendingConnections waits that long
# for its first sample above 0, then its bound + margin from that sample.
function Wait-Expected($expected, $ctx, [int] $sloWait = 240) {
    $open = New-Object System.Collections.ArrayList
    foreach ($e in $expected) { [void]$open.Add($e) }
    while ($open.Count -gt 0) {
        $now = Get-PromNow
        $firing = Get-FiringKeys
        foreach ($e in @($open)) {
            $pendingT0 = if ($e.T0Name -eq "pending") { Get-PendingT0 $ctx.inject $now } else { $null }
            $deadline = if ($e.T0Name -eq "slo" -or ($e.T0Name -eq "pending" -and $null -eq $pendingT0)) { $ctx.inject + $sloWait }
                elseif ($e.T0Name -eq "pending") { $pendingT0 + $e.Bound + $e.Extra + $Margin + 5 }
                else { [double]$ctx[$e.T0Name] + $e.T0Offset + $e.Bound + $e.Extra + $Margin + 5 }
            if ($firing -contains $e.Key) {
                $samples = @(Get-FiringSamples $e.Key $ctx.inject)
                if ($samples.Count -gt 0) { $e.Firing = $samples[0] }
                Log ("{0} firing (first sample {1})" -f $e.Key, $(if ($e.Firing) { Format-Rel $e.Firing $ctx.inject } else { "not yet in ALERTS" }))
                if ($e.Firing) { [void]$open.Remove($e) }
            } elseif ($now -gt $deadline) {
                $e.Missed = $true
                Log ("{0} not firing by its deadline ({1} after the injection)" -f $e.Key, (Format-Rel $deadline $ctx.inject))
                [void]$open.Remove($e)
            }
        }
        if ($open.Count -gt 0) { Start-Sleep -Seconds 1 }
    }
}

function Test-Bounds($expected, $ctx) {
    foreach ($e in $expected) {
        if ($e.Missed -or -not $e.Firing) { Check "$($e.Key) fired" $false "not firing within its bound + margin"; continue }
        $e.T0 = Get-T0 $e $ctx
        if ($null -eq $e.T0) { Check "$($e.Key) within bound" $false "its start point could not be determined"; continue }
        $limit = $e.Bound + $e.Extra + $Margin
        $e.Within = (($e.Firing - $e.T0) -le $limit)
        Check "$($e.Key) within bound" $e.Within ("first firing sample {0} after t0; bound {1:F1} s + {2} s margin = {3:F1} s" -f (Format-Rel $e.Firing $e.T0), ($e.Bound + $e.Extra), $Margin, $limit)
    }
}

function Wait-Resolved($expected, $ctx, [double] $recoveredAt) {
    foreach ($e in $expected) {
        $deadline = $recoveredAt + $e.ResolveWithin
        while ($true) {
            $now = Get-PromNow
            if ((Get-FiringKeys) -notcontains $e.Key) { break }
            if ($now -gt $deadline) { break }
            Start-Sleep -Seconds 2
        }
        $still = (Get-FiringKeys) -contains $e.Key
        $samples = @(Get-FiringSamples $e.Key $ctx.inject)
        if ($samples.Count -gt 0) { $e.Resolved = $samples[-1] }
        Check "$($e.Key) stopped firing" (-not $still) ("last firing sample {0} after recovery (deadline {1} s)" -f $(if ($e.Resolved) { Format-Rel $e.Resolved $recoveredAt } else { "none" }), $e.ResolveWithin)
    }
}

function Save-AlertsJson([string] $name) {
    $raw = (Invoke-WebRequest -UseBasicParsing -TimeoutSec 15 ($Prometheus + "/api/v1/alerts")).Content
    $path = Join-Path $Root "$Evidence\m6-drill-$name-alerts.json"
    $pretty = $raw | & python -c "import json,sys; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True))"
    [IO.File]::WriteAllText($path, (($pretty -join "`n") + "`n"), $Utf8)
    $alerts = @(($raw | ConvertFrom-Json).data.alerts)
    return $alerts
}

function Format-AlertExcerpt($alerts) {
    $lines = @()
    foreach ($a in ($alerts | Sort-Object { Get-AlertKey $_.labels })) {
        $labelText = (($a.labels.PSObject.Properties | Where-Object { $_.Name -notin @("__name__") } | Sort-Object Name | ForEach-Object { '"{0}": "{1}"' -f $_.Name, $_.Value }) -join ", ")
        $lines += ('{{"labels": {{{0}}}, "state": "{1}", "activeAt": "{2}", "value": "{3}"}}' -f $labelText, $a.state, $a.activeAt, $a.value)
    }
    return $lines
}

function Set-DocSection([string] $name, [string[]] $lines) {
    $text = [IO.File]::ReadAllText($Doc).Replace("`r`n", "`n")
    $begin = "<!-- drill:$name -->"
    $end = "<!-- /drill:$name -->"
    $i = $text.IndexOf($begin)
    $j = $text.IndexOf($end)
    if ($i -lt 0 -or $j -lt $i) { throw "markers for $name are missing from $Doc" }
    $text = $text.Substring(0, $i + $begin.Length) + "`n" + (($lines -join "`n").TrimEnd()) + "`n" + $text.Substring($j)
    [IO.File]::WriteAllText($Doc, $text, $Utf8)
}

# Runs one drill. $d: Name, Title, Chaos (bool), Expected, Allowed, Setup/Inject/Recover scriptblocks taking $ctx,
# Injection/Recovery descriptions. Records everything into the doc section; returns $true when every check passed.
function Invoke-Drill($d) {
    $before = $script:checks.Count
    $ctx = @{ notes = New-Object System.Collections.Generic.List[string] }
    $injected = $false
    $recovered = $false
    $captured = @()
    $shot = $null
    try {
        Wait-Quiet "before $($d.Name)" $QuietWaitMinutes
        & $d.Setup $ctx | Out-Null
        $ctx.inject = Get-PromNow
        Log ("{0}: injecting at {1} (Prometheus time())" -f $d.Name, (Format-Ts $ctx.inject))
        $injected = $true
        & $d.Inject $ctx | Out-Null
        Wait-Expected $d.Expected $ctx
        if ($d.AfterFiring) { & $d.AfterFiring $d $ctx | Out-Null }
        if (@($d.Expected | Where-Object { $_.Firing }).Count -gt 0) {
            $ctx.captureAt = Get-PromNow
            $captured = @(Save-AlertsJson $d.Name)
            $png = "$Evidence\m6-drill-$($d.Name).png"
            $from = [long](($ctx.inject - 300) * 1000)
            $to = [long](($ctx.captureAt + 30) * 1000)
            $shot = Save-DashboardScreenshot (Join-Path $Root $png) 1920 2560 ("from={0}&to={1}" -f $from, $to)
            Check "$($d.Name): alerts JSON and screenshot saved" ($null -ne $shot) ("{0} alerts; {1}" -f $captured.Count, $(if ($shot) { "{0}x{1} PNG" -f $shot.Width, $shot.Height } else { "no PNG" }))
        }
    }
    catch {
        Check "$($d.Name) aborted" $false $_.Exception.Message
    }
    finally {
        if ($injected) {
            try {
                $ctx.recover = Get-PromNow
                Log ("{0}: recovering at {1}" -f $d.Name, (Format-Ts $ctx.recover))
                & $d.Recover $ctx | Out-Null
                $recovered = $true
            } catch { Check "$($d.Name) recovery" $false $_.Exception.Message }
        }
    }
    if ($injected) {
        try {
            Test-Bounds $d.Expected $ctx
            if ($recovered) { Wait-Resolved $d.Expected $ctx $ctx.recover }
            $ctx.end = Get-PromNow
            Test-Window $d $ctx
        } catch { Check "$($d.Name) evaluation" $false $_.Exception.Message }
    }
    $ok = (@($script:checks | Select-Object -Skip $before | Where-Object { $_.Result -ne "PASS" }).Count -eq 0)
    try { Set-DocSection $d.Name (Format-DrillSection $d $ctx $captured $shot $before $ok) } catch { Check "$($d.Name): doc section" $false $_.Exception.Message }
    return $ok
}

# One range query over [injection, end]: any firing alert outside the expected and allowed sets fails, and LedgerDrift
# fails a chaos drill.
function Test-Window($d, $ctx) {
    $window = @(Get-WindowFiringKeys $ctx.inject $ctx.end)
    $listed = @($d.Expected | ForEach-Object { $_.Key }) + @($d.Allowed)
    $other = @($window | Where-Object { $listed -notcontains $_ })
    Check "$($d.Name): no alert outside the expected and allowed sets" ($other.Count -eq 0) ("fired in the window: {0}" -f $(if ($window.Count) { $window -join ", " } else { "none" }))
    if ($d.Chaos) { Check "$($d.Name): LedgerDrift never fired" ($window -notcontains "LedgerDrift") "range query over the drill window" }
    $ctx.window = $window
}

function Format-DrillSection($d, $ctx, $captured, $shot, [int] $before, [bool] $ok) {
    $L = New-Object System.Collections.Generic.List[string]
    $L.Add("### $($d.Title)")
    $L.Add("")
    $L.Add("Result: **$(if ($ok) { 'PASS' } else { 'FAIL' })**. Every time below is on Prometheus's clock: $Label.")
    $L.Add("")
    $L.Add("- **Fault:** $($d.Injection)")
    if ($ctx.inject) { $L.Add("- **Injection time:** $(Format-Ts $ctx.inject) (Prometheus ``time()`` just before injecting)") }
    foreach ($n in $ctx.notes) { $L.Add("- $n") }
    $L.Add("- **Recovery:** $($d.Recovery)$(if ($ctx.recover) { ', at ' + (Format-Rel $ctx.recover $ctx.inject) + ' after the injection' })")
    $L.Add("")
    $L.Add("| Alert | Set | Start point t0 | Bound (alerts.md) + 10 s margin | First firing sample | Within | Last firing sample |")
    $L.Add("|---|---|---|---|---|---|---|")
    foreach ($e in $d.Expected) {
        $t0 = if ($null -ne $e.T0) { "$(Format-Ts $e.T0) ($(Format-Rel $e.T0 $ctx.inject))" } else { "n/a" }
        $fire = if ($e.Firing -and $null -ne $e.T0) { "$(Format-Ts $e.Firing) ($(Format-Rel $e.Firing $e.T0) after t0)" } elseif ($e.Firing) { "$(Format-Ts $e.Firing)" } else { "not fired" }
        $res = if ($e.Resolved) { "$(Format-Ts $e.Resolved) ($(Format-Rel $e.Resolved $ctx.recover) after recovery)" } else { "n/a" }
        $L.Add(("| {0} | expected | {1} | {2}; {3:F1} + {4} = {5:F1} s | {6} | {7} | {8} |" -f $e.Key, $t0, $e.BoundText, ($e.Bound + $e.Extra), $Margin, ($e.Bound + $e.Extra + $Margin), $fire, $(if ($e.Within) { "yes" } else { "**no**" }), $res))
    }
    foreach ($a in $d.Allowed) {
        $seen = if ($ctx.window -contains $a) { "fired" } else { "did not fire" }
        $L.Add("| $a | allowed | | | $seen | | |")
    }
    $L.Add("")
    $L.Add("Allowed, and why: $($d.AllowedWhy)")
    $L.Add("")
    $L.Add("Alerts with a firing sample between the injection and the end of the drill (range query): $(if ($ctx.window) { ($ctx.window | ForEach-Object { '``' + $_ + '``' }) -join ', ' } else { 'none' }).")
    $L.Add("")
    $L.Add("Checks:")
    $L.Add("")
    foreach ($c in ($script:checks | Select-Object -Skip $before)) { $L.Add("- $($c.Result) $($c.Check): $($c.Detail)") }
    if ($captured.Count -gt 0) {
        $L.Add("")
        $L.Add("``/api/v1/alerts`` while firing, at $(Format-Ts $ctx.captureAt) (excerpt; full response: ``$($Evidence.Replace('\','/'))/m6-drill-$($d.Name)-alerts.json``):")
        $L.Add("")
        $L.Add('```json')
        foreach ($x in (Format-AlertExcerpt $captured)) { $L.Add($x) }
        $L.Add('```')
    }
    if ($shot) {
        $L.Add("")
        $L.Add("![$($d.Name) dashboard while firing](../evidence/m6-drill-$($d.Name).png)")
    }
    $L.Add("")
    return $L.ToArray()
}

# --- scenarios ----------------------------------------------------------------------------------------------------
$SloTimeliness = @("SLOFastBurn{slo=settlement_timeliness}", "SLOSlowBurn{slo=settlement_timeliness}")

function New-DriftDrill {
    return @{
        Name = "drift"; Title = "5. Drift (D-117's technique)"; Chaos = $false
        Injection = "as settlement_worker (a grant it holds, D-117), ``UPDATE accounts SET balance = balance + 1.00`` on the drill's own customer account, without an entry"
        Recovery = "the reverse UPDATE; the balance is back to its value before the drill"
        Expected = @(New-Expected "LedgerDrift" 75 "inject" 0 "the next run: 60 + 5 + 5 + 5 = 75 s plus the detecting run's duration" 120)
        Allowed = @(); AllowedWhy = "none."
        AfterFiring = { param($d, $ctx) Add-DriftRunDuration $d $ctx }
        Setup = {
            param($ctx)
            $ctx.account = New-Account "CUSTOMER"
            Invoke-Api "POST" "/v1/deposits" @{ account_id = $ctx.account; amount = "100.00" } $script:apiKey.Key | Out-Null
            $ctx.balance = @(Invoke-Sql "SELECT balance FROM accounts WHERE id = $($ctx.account);")[0]
        }
        Inject = {
            param($ctx)
            $rows = @(Invoke-Sql "UPDATE accounts SET balance = balance + 1.00 WHERE id = $($ctx.account) RETURNING id;" -AsWorker)
            if ($rows.Count -ne 1) { throw "the drift UPDATE changed $($rows.Count) rows" }
            $ctx.notes.Add("Account $($ctx.account): balance $($ctx.balance) before; one row updated (UPDATE ... RETURNING returned 1 row).")
        }
        Recover = {
            param($ctx)
            $rows = @(Invoke-Sql "UPDATE accounts SET balance = balance - 1.00 WHERE id = $($ctx.account) RETURNING balance;" -AsWorker)
            Check "drift: repaired" ($rows.Count -eq 1 -and $rows[0] -eq $ctx.balance) ("balance after the reverse UPDATE {0}, before the drill {1}" -f ($rows -join ","), $ctx.balance)
        }
    }
}

# The detecting run's duration, from the worker's reconciliation_completed line (no metric carries it), added to
# LedgerDrift's bound before it is checked.
function Add-DriftRunDuration($d, $ctx) {
    $e = $d.Expected[0]
    $since = Format-Ts $ctx.inject
    $lines = (Compose "worker logs" @("logs", "--no-log-prefix", "--since", "15m", "settlement-worker")).Output
    $runs = @($lines | Where-Object { $_ -match '"event": "reconciliation_completed"' } | ForEach-Object { $_ | ConvertFrom-Json } |
        Where-Object { $_.timestamp -ge $since -and [int]$_.drifted_accounts -gt 0 } | Select-Object -First 1)
    if ($runs.Count -eq 1) {
        $e.Extra = [double]$runs[0].duration_ms / 1000
        $ctx.notes.Add("Detecting run: as_of $($runs[0].as_of), drifted_accounts $($runs[0].drifted_accounts), duration_ms $($runs[0].duration_ms) (added to the bound).")
    } else { $ctx.notes.Add("No reconciliation_completed line with drift after the injection was found; the bound has no run duration added.") }
}

function New-DeadLetterDrill {
    return @{
        Name = "dead-letter"; Title = "4. Dead letter"; Chaos = $false
        Injection = "one non-JSON value produced to ``ledger.payments.v1`` with kafka-console-producer in the kafka container (poison, dead-lettered on the first failure, D-107)"
        Recovery = "none needed; the alert's first-appearance term (``unless ... offset 5m``) ends about 5 minutes after the counter series first appeared. The DLQ entry stays (dev stack)"
        Expected = @(New-Expected "DeadLetterProduced" 10 "inject" 0 "0 + 5 + 5 = 10 s from the dead letter (the produce)" 330)
        Allowed = @(); AllowedWhy = "none."
        Setup = { param($ctx) }
        Inject = {
            param($ctx)
            $value = "drill-poison-not-json-" + [guid]::NewGuid().ToString("N").Substring(0, 8)
            $previous = $ErrorActionPreference
            $ErrorActionPreference = "Continue"
            try { $out = @($value | & docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $KafkaInternal --topic $Topic 2>&1 | ForEach-Object { "$_" }); $code = $LASTEXITCODE }
            finally { $ErrorActionPreference = $previous }
            if ($code -ne 0) { throw "kafka-console-producer failed (exit $code): $($out -join ' | ')" }
            $ctx.notes.Add("Produced value ``$value`` (no key, no headers).")
        }
        Recover = {
            param($ctx)
            $dl = @(Invoke-PromQuery $Prometheus "settlement_dead_letters_total")
            $ctx.notes.Add("``settlement_dead_letters_total``: " + (($dl | ForEach-Object { "{0}={1}" -f $_.metric.error_class, $_.value[1] }) -join ", ") + ".")
            $total = 0.0; foreach ($x in $dl) { $total += [double]$x.value[1] }
            Check "dead-letter: one dead letter counted" ($total -ge 1) (($dl | ForEach-Object { "error_class={0}: {1}" -f $_.metric.error_class, $_.value[1] }) -join "; ")
        }
    }
}

function New-WorkerDownDrill {
    return @{
        Name = "worker-down"; Title = "1. Worker down (chaos #1)"; Chaos = $true
        Injection = "``docker compose kill settlement-worker``, then 5 payments of 10.00 authorized"
        Recovery = "``docker compose start settlement-worker``; the derived lag drains to 0 and the 5 payments reach SETTLED"
        Expected = @(
            (New-Expected "SettlementWorkerDown" 45 "inject" 0 "5 + 5 + 5 + 30 = 45 s from the kill" 60),
            (New-Expected "ReconciliationStale" 75 "inject" 0 "absent() branch, the series stale from the first failed scrape: 0 + 5 + 5 + 5 + 60 = 75 s from the kill" 120),
            (New-Expected "SettlementLagNotDraining" 75 "firstAuthorize" 120 "lag above 0 for 2 m from the first authorize, then 0 + 5 + 5 + 5 + 60 = 75 s" 180))
        Allowed = $SloTimeliness
        AllowedWhy = "the 5 payments settle minutes after authorize, past SLO-3's 30 s, and with few settlements in the windows both burn windows pass their thresholds (D-170)."
        Setup = {
            param($ctx)
            $ctx.customer = New-Account "CUSTOMER"; $ctx.merchant = New-Account "MERCHANT"
            Invoke-Api "POST" "/v1/deposits" @{ account_id = $ctx.customer; amount = "100.00" } $script:apiKey.Key | Out-Null
        }
        Inject = {
            param($ctx)
            Compose "kill the worker" @("kill", "settlement-worker") | Out-Null
            $ctx.firstAuthorize = Get-PromNow
            $ctx.payments = New-Payments $ctx.customer $ctx.merchant 5 "10.00"
            $ctx.notes.Add("First authorize at $(Format-Rel $ctx.firstAuthorize $ctx.inject) after the injection; payments $($ctx.payments -join ', ').")
        }
        Recover = {
            param($ctx)
            Compose "start the worker" @("start", "settlement-worker") | Out-Null
            Wait-Healthy "settlement-worker" 120
            $s = Wait-Settled $ctx.payments 180
            Check "worker-down: the payments settled" $s.Ok $s.Detail
            try { Wait-Until "lag 0" 120 { $script:lagNow = Get-Scalar "ledger:settlement_lag:sum"; $script:lagNow -eq 0 } | Out-Null } catch { }
            Check "worker-down: derived lag drained to 0" ($script:lagNow -eq 0) "ledger:settlement_lag:sum = $script:lagNow"
        }
    }
}

function New-OutboxAgeDrill {
    return @{
        Name = "outbox-age"; Title = "3. Outbox age (chaos #3)"; Chaos = $true
        Injection = "``docker compose stop kafka``, then 5 payments of 10.00 authorized"
        Recovery = "``docker compose start kafka``; the backlog drains and the 5 payments reach SETTLED"
        Expected = @(New-Expected "OutboxBacklogOld" 15 "firstAuthorize" 60 "the oldest row turns 60 s old 60 s after the first authorize, then 5 + 5 + 5 = 15 s" 180)
        Allowed = @("KafkaExporterDown") + $SloTimeliness
        AllowedWhy = "KafkaExporterDown if kafka-exporter's scrapes fail without a broker; the settlement_timeliness burns because the payments settle after the broker returns, past SLO-3's 30 s (D-170)."
        Setup = {
            param($ctx)
            $ctx.customer = New-Account "CUSTOMER"; $ctx.merchant = New-Account "MERCHANT"
            Invoke-Api "POST" "/v1/deposits" @{ account_id = $ctx.customer; amount = "100.00" } $script:apiKey.Key | Out-Null
        }
        Inject = {
            param($ctx)
            Compose "stop kafka" @("stop", "kafka") | Out-Null
            $ctx.firstAuthorize = Get-PromNow
            $ctx.payments = New-Payments $ctx.customer $ctx.merchant 5 "10.00"
            $ctx.notes.Add("First authorize at $(Format-Rel $ctx.firstAuthorize $ctx.inject) after the injection; payments $($ctx.payments -join ', ').")
        }
        Recover = {
            param($ctx)
            Compose "start kafka" @("start", "kafka") | Out-Null
            Wait-Healthy "kafka" 180
            $running = (Compose "list running services" @("ps", "--status", "running", "--services")).Output | ForEach-Object { $_.Trim() }
            $ctx.notes.Add("Services running after the outage: $($running -join ', ').")
            $s = Wait-Settled $ctx.payments 240
            Check "outbox-age: the payments settled" $s.Ok $s.Detail
            try { Wait-Until "backlog 0" 120 { $script:backlog = Get-Scalar 'sum(ledger_outbox_unpublished_rows{owned="true"})'; $script:backlog -eq 0 } | Out-Null } catch { }
            Check "outbox-age: backlog drained" ($script:backlog -eq 0) "unpublished owned rows = $script:backlog"
        }
    }
}

function New-HikariDrill {
    return @{
        Name = "hikari-pending"; Title = "2. Hikari pending connections (chaos #2)"; Chaos = $true
        Injection = "a psql session as settlement_worker holds ``SELECT ... FOR UPDATE`` on one account while scripts\drill_load.py runs 3 x hikaricp_connections_max concurrent transfers from it"
        Recovery = "``COMMIT`` releases the lock; the load stops 10 s later"
        Expected = @(
            (New-Expected "HikariPendingConnections" 35 "pending" 0 "5 + 30 = 35 s from the first sample with hikaricp_connections_pending > 0 (alerts.md)" 60),
            (New-Expected "SLOFastBurn{slo=write_availability}" 15 "slo" 0 "15 s after both windows' burn rates pass 8.4 (t0: the first 1 s step where both recorded rates are above it)" 600))
        Allowed = @("SLOSlowBurn{slo=write_availability}", "SLOFastBurn{slo=write_latency}", "SLOSlowBurn{slo=write_latency}")
        AllowedWhy = "the lock-timeout 503s are 5xx, so write_availability's slow burn passes too; transfers queued for a connection when the lock is released succeed late, which can burn write_latency (D-170)."
        Setup = {
            param($ctx)
            $ctx.source = New-Account "CUSTOMER"; $ctx.target = New-Account "CUSTOMER"
            Invoke-Api "POST" "/v1/deposits" @{ account_id = $ctx.source; amount = "100.00" } $script:apiKey.Key | Out-Null
            $ctx.pool = [int](Get-Scalar "max(hikaricp_connections_max)")
            $ctx.stopFile = Join-Path ([IO.Path]::GetTempPath()) ("drill-load-stop-" + [guid]::NewGuid().ToString("N"))
        }
        Inject = {
            param($ctx)
            $ctx.holder = Start-Captured "docker" 'compose exec -T -e PGPASSWORD postgres sh -c "exec psql -X -q -At -v ON_ERROR_STOP=1 -h postgres -U settlement_worker -d $POSTGRES_DB"' @{ PGPASSWORD = (Get-WorkerPassword) }
            $ctx.holder.StandardInput.WriteLine("BEGIN;")
            $ctx.holder.StandardInput.WriteLine("SELECT pg_backend_pid();")
            $ctx.holder.StandardInput.WriteLine("SELECT id FROM accounts WHERE id = $($ctx.source) FOR UPDATE;")
            $ctx.holder.StandardInput.Flush()
            $ctx.holderPid = Read-LineWithin $ctx.holder 30000 "the lock holder's backend pid"
            $locked = Read-LineWithin $ctx.holder 30000 "the lock holder's FOR UPDATE"
            if ($locked -ne "$($ctx.source)") { throw "FOR UPDATE returned '$locked'" }
            $ctx.loadStart = Get-PromNow
            $ctx.load = Start-Captured "python" ('"{0}" --from-account {1} --to-account {2} --concurrency {3} --stop-file "{4}" --max-seconds 300' -f (Join-Path $PSScriptRoot "drill_load.py"), $ctx.source, $ctx.target, (3 * $ctx.pool), $ctx.stopFile) @{ DRILL_API_KEY = $script:apiKey.Key }
            $started = Read-LineWithin $ctx.load 30000 "drill_load.py's start line"
            $blocked = 0
            try { Wait-Until "requests blocked on the holder" 20 { $script:blockedNow = [int](@(Invoke-Sql "SELECT count(*) FROM pg_stat_activity WHERE $($ctx.holderPid) = ANY(pg_blocking_pids(pid));")[0]); $script:blockedNow -ge 1 } | Out-Null } catch { }
            Check "hikari-pending: requests blocked on the holder's backend (pg_blocking_pids, D-052)" ($script:blockedNow -ge 1) ("{0} backends blocked by pid {1}; pool max {2}; load {3}" -f $script:blockedNow, $ctx.holderPid, $ctx.pool, $started)
            $ctx.notes.Add("Lock holder backend pid $($ctx.holderPid) on account $($ctx.source); $($script:blockedNow) backends blocked by it (pg_blocking_pids); load: $(3 * $ctx.pool) threads (pool max $($ctx.pool)), started at $(Format-Rel $ctx.loadStart $ctx.inject) after the injection.")
        }
        Recover = {
            param($ctx)
            if ($ctx.holder -and -not $ctx.holder.HasExited) {
                $ctx.holder.StandardInput.WriteLine("COMMIT;")
                $ctx.holder.StandardInput.Close()
                if (-not $ctx.holder.WaitForExit(30000)) { $ctx.holder.Kill() }
            }
            Start-Sleep -Seconds 10
            [IO.File]::WriteAllText($ctx.stopFile, "stop")
            if ($ctx.load) {
                if (-not $ctx.load.WaitForExit(90000)) { $ctx.load.Kill() }
                $summary = ($ctx.load.StandardOutput.ReadToEnd() -split "`n" | Where-Object { $_ -match "by_status" } | Select-Object -Last 1)
                $ctx.notes.Add("Load summary (drill_load.py): $summary.")
            }
            Remove-Item $ctx.stopFile -ErrorAction SilentlyContinue
        }
    }
}

# --- re-evaluation ------------------------------------------------------------------------------------------------
function Get-DocSection([string] $name) {
    $text = [IO.File]::ReadAllText($Doc).Replace("`r`n", "`n")
    $begin = "<!-- drill:$name -->"
    $i = $text.IndexOf($begin)
    $j = $text.IndexOf("<!-- /drill:$name -->")
    if ($i -lt 0 -or $j -lt $i) { throw "markers for $name are missing from $Doc" }
    return @($text.Substring($i + $begin.Length, $j - $i - $begin.Length).Trim("`n") -split "`n")
}

function ConvertFrom-Iso([string] $iso) {
    return [DateTimeOffset]::Parse($iso, [Globalization.CultureInfo]::InvariantCulture).ToUnixTimeMilliseconds() / 1000.0
}

# See -Reevaluate in the help. Only hikari-pending has a re-evaluation (its bound's start point changed after its run).
function Invoke-Reevaluation([string] $name, [double] $inject, [double] $recover) {
    if ($name -ne "hikari-pending") { throw "-Reevaluate supports hikari-pending only" }
    $d = New-HikariDrill
    $before = $script:checks.Count
    $old = Get-DocSection $name
    $ctx = @{ notes = New-Object System.Collections.Generic.List[string]; inject = $inject; recover = $recover }
    $ctx.end = $recover + (($d.Expected | ForEach-Object { $_.ResolveWithin } | Measure-Object -Maximum).Maximum) + 60
    $now = Get-PromNow
    if ($ctx.end -gt $now) { throw "the drill window ends at $(Format-Ts $ctx.end), after now" }
    $ctx.notes.Add(("**Re-evaluated** at {0} from Prometheus's retained data (``-Reevaluate``), without re-running the drill: the t0s, first and last firing samples and the window checks are recomputed over {1} to {2} (recovery + the longest resolve deadline + 60 s). Lines and checks marked (live run) are carried over from the run's own section; the alerts JSON and the screenshot are the run's own files." -f (Format-Ts $now), (Format-Ts $inject), (Format-Ts $ctx.end)))
    $inChecks = $false
    $carried = 0
    foreach ($line in $old) {
        if ($line -eq "Checks:") { $inChecks = $true; continue }
        if ($line.StartsWith("|")) { $inChecks = $false }
        if (-not $inChecks -and $line -match '^- (?!\*\*)(?:\(live run\) )?(.+)$' -and $line -notmatch '^- (PASS|FAIL) ') { $ctx.notes.Add("(live run) " + $Matches[1]); $carried++ }
        if ($inChecks -and $line -match '^- (PASS|FAIL) (?:\(live run\) )?(hikari-pending: (?:requests blocked[^:]*|alerts JSON and screenshot saved)): (.*)$') {
            $script:checks.Add([pscustomobject]@{ Check = "(live run) " + $Matches[2]; Result = $Matches[1]; Detail = $Matches[3] })
            Log ("{0} (live run) {1}: {2}" -f $Matches[1], $Matches[2], $Matches[3]); $carried++
        }
        if ($line -match 'while firing, at (\S+Z) \(excerpt') { $ctx.captureAt = ConvertFrom-Iso $Matches[1] }
    }
    Check "hikari-pending: live-run facts carried over" ($carried -eq 4 -and $ctx.captureAt) ("{0} lines and checks (2 notes, 2 checks expected); capture time {1}" -f $carried, $(if ($ctx.captureAt) { Format-Ts $ctx.captureAt } else { "not found" }))
    $captured = @((Get-Content -Raw (Join-Path $Root "$Evidence\m6-drill-$name-alerts.json") | ConvertFrom-Json).data.alerts)
    $shot = Get-PngSize (Join-Path $Root "$Evidence\m6-drill-$name.png")
    foreach ($e in $d.Expected) {
        $samples = @(Get-FiringSamplesIn $e.Key $inject $ctx.end)
        if ($samples.Count -gt 0) { $e.Firing = $samples[0]; $e.Resolved = $samples[-1] } else { $e.Missed = $true }
    }
    Test-Bounds $d.Expected $ctx
    foreach ($e in $d.Expected) {
        $stopped = $e.Resolved -and ($e.Resolved - $recover) -le $e.ResolveWithin
        Check "$($e.Key) stopped firing" $stopped ("last firing sample {0} after recovery (deadline {1} s; no firing sample after it up to the window's end)" -f $(if ($e.Resolved) { Format-Rel $e.Resolved $recover } else { "none" }), $e.ResolveWithin)
    }
    Test-Window $d $ctx
    $ok = (@($script:checks | Select-Object -Skip $before | Where-Object { $_.Result -ne "PASS" }).Count -eq 0)
    Set-DocSection $name (Format-DrillSection $d $ctx $captured $shot $before $ok)
    return $ok
}

# --- baseline -----------------------------------------------------------------------------------------------------
function Invoke-Baseline {
    $before = $script:checks.Count
    $notes = New-Object System.Collections.Generic.List[string]
    $sloBurns = @()
    try {
        Wait-Quiet "before the baseline" $QuietWaitMinutes
        # Warm-up the SLOs don't count: accounts (not an SLO route), balance reads (GET), and writes rejected with
        # statuses both write SLOs exclude (400/404/409/422).
        $warm = @()
        for ($i = 0; $i -lt 10; $i++) { $warm += New-Account "CUSTOMER" }
        foreach ($a in $warm) { for ($k = 0; $k -lt 3; $k++) { Invoke-Api "GET" "/v1/accounts/$a/balance" $null $script:apiKey.Key | Out-Null } }
        $statuses = @()
        for ($i = 0; $i -lt 10; $i++) {
            $statuses += Invoke-Raw "POST" "/v1/deposits" @{ account_id = $warm[$i]; amount = "-1.00" }
            $statuses += Invoke-Raw "POST" "/v1/transfers" @{ from_account_id = $warm[$i]; to_account_id = $warm[$i]; amount = "1.00" }
            $statuses += Invoke-Raw "POST" "/v1/payments" @{ customer_account_id = $warm[$i]; merchant_account_id = 999999999; amount = "1.00" }
        }
        $byStatus = ($statuses | Group-Object | Sort-Object Name | ForEach-Object { "{0} x{1}" -f $_.Name, $_.Count }) -join ", "
        $counted = @($statuses | Where-Object { @(400, 401, 404, 409, 422) -notcontains $_ })
        Check "baseline: warm-up writes all have SLO-excluded statuses" ($counted.Count -eq 0) $byStatus
        $notes.Add("Warm-up: 10 accounts, 30 balance reads, 30 rejected writes ($byStatus).")
        # The workload, with the worker running.
        $c1 = New-Account "CUSTOMER"; $c2 = New-Account "CUSTOMER"; $m = New-Account "MERCHANT"
        Invoke-Api "POST" "/v1/deposits" @{ account_id = $c1; amount = "200.00" } $script:apiKey.Key | Out-Null
        Invoke-Api "POST" "/v1/deposits" @{ account_id = $c2; amount = "50.00" } $script:apiKey.Key | Out-Null
        Invoke-Api "POST" "/v1/transfers" @{ from_account_id = $c1; to_account_id = $c2; amount = "5.00" } $script:apiKey.Key | Out-Null
        $payments = New-Payments $c1 $m 5 "10.00"
        $s = Wait-Settled $payments 60
        Check "baseline: workload payments settled" $s.Ok $s.Detail
        $notes.Add("Workload: 2 deposits, 1 transfer, 5 payments of 10.00 with the worker running.")
        $t = Get-PromNow
        $notes.Add("Workload done at $(Format-Ts $t); checked 120 s later.")
        Start-Sleep -Seconds 120
        $firing = @(Get-FiringKeys)
        $sloBurns = @($firing | Where-Object { $_ -match '^SLO(Fast|Slow)Burn\{' })
        $others = @($firing | Where-Object { $_ -notmatch '^SLO(Fast|Slow)Burn\{' })
        if ($sloBurns.Count -gt 0) {
            $notes.Add("SLO burns firing 120 s after the workload (recorded, then waited out): $($sloBurns -join ', ').")
            foreach ($k in $sloBurns) { $f = @(Get-FiringSamples $k ($t - 600)); if ($f.Count) { $notes.Add("$k first firing sample $(Format-Ts $f[0]).") } }
        }
        Check "baseline: no non-SLO alert firing 120 s after the workload" ($others.Count -eq 0) ("firing: {0}" -f $(if ($firing.Count) { $firing -join ", " } else { "none" }))
        if ($others.Count -eq 0 -and $sloBurns.Count -gt 0) {
            Wait-Quiet "the baseline's SLO burns to clear" $QuietWaitMinutes
            $again = @(Get-FiringKeys)
            Check "baseline: re-check after the windows cleared" ($again.Count -eq 0) ("firing: {0}" -f $(if ($again.Count) { $again -join ", " } else { "none" }))
        } elseif ($others.Count -eq 0) {
            Check "baseline: ALERTS{alertstate=""firing""} empty" ((@(Invoke-PromQuery $Prometheus 'ALERTS{alertstate="firing"}')).Count -eq 0) "120 s after the workload"
        }
    } catch { Check "baseline aborted" $false $_.Exception.Message }
    $ok = (@($script:checks | Select-Object -Skip $before | Where-Object { $_.Result -ne "PASS" }).Count -eq 0)
    $L = @("### Baseline", "", "Result: **$(if ($ok) { 'PASS' } else { 'FAIL' })**. Times on Prometheus's clock: $Label.", "")
    $L += @($notes | ForEach-Object { "- $_" })
    $L += @("", "Checks:", "")
    $L += @($script:checks | Select-Object -Skip $before | ForEach-Object { "- $($_.Result) $($_.Check): $($_.Detail)" })
    $L += ""
    Set-DocSection "baseline" $L
    return $ok
}

# --- main ---------------------------------------------------------------------------------------------------------
Push-Location $Root
$savedHash = [Environment]::GetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", "Process")
if ($Reevaluate) {
    try {
        $ok = Invoke-Reevaluation $Reevaluate (ConvertFrom-Iso $InjectedAt) (ConvertFrom-Iso $RecoveredAt)
        Log "=== $Reevaluate re-evaluation $(if ($ok) { 'PASS' } else { 'FAIL' }) ==="
    } catch { Check "drill-alert re-evaluation" $false $_.Exception.Message }
    finally { Pop-Location }
    exit (Write-Summary "; the stack wasn't touched")
}
try {
    $running = (Compose "list running services" @("ps", "--status", "running", "--services")).Output | ForEach-Object { $_.Trim() }
    foreach ($service in @("ledger-api", "settlement-worker", "kafka", "postgres", "prometheus", "grafana", "kafka-exporter")) {
        if ($running -notcontains $service) { throw "$service isn't running" }
    }
    $versions = @(Invoke-PromQuery $Prometheus "settlement_worker_build_info") | ForEach-Object { $_.metric.version }
    Log "stack: settlement-worker version $($versions -join ',')"
    $script:apiKey = New-ApiKey
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $script:apiKey.Hash, "Process")
    Log "per-run API key generated (only its SHA-256 reaches Compose); recreating ledger-api once for this invocation"
    Compose "recreate ledger-api" @("up", "-d", "--force-recreate", "--no-deps", "ledger-api") | Out-Null
    Wait-Healthy "ledger-api" 240
    foreach ($name in $Scenario) {
        Log "=== $name ==="
        $result = switch ($name) {
            "baseline" { Invoke-Baseline }
            "drift" { Invoke-Drill (New-DriftDrill) }
            "dead-letter" { Invoke-Drill (New-DeadLetterDrill) }
            "worker-down" { Invoke-Drill (New-WorkerDownDrill) }
            "outbox-age" { Invoke-Drill (New-OutboxAgeDrill) }
            "hikari-pending" { Invoke-Drill (New-HikariDrill) }
        }
        $ok = [bool](@($result)[-1])
        Log "=== $name $(if ($ok) { 'PASS' } else { 'FAIL' }) ==="
        if (-not $ok) { Log "stopping: $name failed"; break }
    }
}
catch {
    Check "drill-alert" $false $_.Exception.Message
}
finally {
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $savedHash, "Process")
    Pop-Location
}
exit (Write-Summary "; the stack is left up")
