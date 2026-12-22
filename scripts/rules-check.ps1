<#
.SYNOPSIS
Live check of the Prometheus rules against the running Compose stack (D-169). Not run in CI.

.DESCRIPTION
promtool tests feed synthetic series under whatever names a test uses, so only a running Prometheus shows a rule
written against a metric that doesn't exist. Run scripts\compose-smoke.ps1 first (it builds the images and starts
ledger-api and settlement-worker).
1. Recreates the prometheus container (docker compose up -d --force-recreate --wait prometheus), so it loads
   infra/prometheus/rules/*.yml as committed in the working tree, and notes Prometheus's time() once it answers.
2. Runs scripts\observability-smoke.ps1 as the workload (accounts, a deposit, a transfer, payments settled after a
   worker stop and start).
3. /api/v1/rules: the groups ledger-recording, slo, slo-7d and ledger-alerts are loaded, and once every rule has been
   evaluated (slo-7d runs every 60 s) every rule has health "ok" and no lastError.
4. Every metric name a rule references, found by walking /api/v1/parse_query's tree for vector and matrix selectors:
   a recording-rule name (with a colon) must be recorded by a loaded rule; any other name must have a sample since
   step 1 (/api/v1/label/__name__/values?start=), or be declared in /api/v1/metadata, which is how a labelled counter
   created on its first increment appears before then (D-125: settlement_dead_letters_total,
   settlement_retries_total). Names found only in metadata are listed separately.
5. POST requests on /v1/deposits, /v1/transfers and /v1/payments each have a series (SLO-1 and SLO-2 read them).
6. ledger:settlement_lag:partition parses to the same tree as Get-DerivedLagExpr (the expression the smokes assert on).
7. ledger:reconciliation_fresh:bool reports a fresh run (the workload restarts the worker; its first completed run
   can take an interval), then, 15 s later, for information: alerts firing in /api/v1/alerts, each with its ALERTS{alertstate="firing"} series (D-169's
   "fired"). On a stack with leftover AUTHORIZED payments from a bench, OldestAuthorizedPaymentAge fires.
Leaves the stack up. Exit 0 when every check passed, 1 otherwise.

.EXAMPLE
.\scripts\rules-check.ps1
#>
param(
    [int] $TimeoutSeconds = 150
)
$ErrorActionPreference = "Stop"
$SmokeName = "rules-check"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Prometheus = "http://127.0.0.1:9090"
$ExpectedGroups = @("ledger-recording", "slo", "slo-7d", "ledger-alerts")
$WriteRoutes = @("/v1/deposits", "/v1/transfers", "/v1/payments")
[Console]::OutputEncoding = [Text.Encoding]::UTF8

function Get-Prom([string] $path) {
    $r = Invoke-RestMethod -TimeoutSec 15 ($Prometheus + $path)
    if ($r.status -ne "success") { throw "GET $path failed" }
    return $r.data
}
function Get-Tree([string] $promql) {
    $r = Invoke-RestMethod -TimeoutSec 15 -Method Post -Uri ($Prometheus + "/api/v1/parse_query") -Body @{ query = $promql }
    if ($r.status -ne "success") { throw "parse_query failed: $promql" }
    return $r.data
}
# Every selector name in a parse_query tree.
function Get-SelectorNames($node) {
    $names = New-Object System.Collections.Generic.List[string]
    $stack = New-Object System.Collections.Stack
    $stack.Push($node)
    while ($stack.Count -gt 0) {
        $n = $stack.Pop()
        if ($null -eq $n) { continue }
        if ($n -is [System.Array]) { foreach ($x in $n) { $stack.Push($x) }; continue }
        if ($n -isnot [System.Management.Automation.PSCustomObject]) { continue }
        if (($n.type -eq "vectorSelector" -or $n.type -eq "matrixSelector") -and $n.name) { $names.Add([string] $n.name) }
        foreach ($p in $n.PSObject.Properties) { $stack.Push($p.Value) }
    }
    return @($names | Sort-Object -Unique)
}
function Get-FamilyName([string] $name) { return ($name -replace "_(total|bucket|count|sum|created)$", "") }

$exitCode = 1
$step = "recreate prometheus"
try {
    Compose "recreate prometheus" @("up", "-d", "--force-recreate", "--wait", "prometheus") | Out-Null
    Wait-Until "Prometheus answering" 60 { try { $null -ne (Invoke-PromQuery $Prometheus "time()") } catch { $false } } | Out-Null
    # A scalar result is [timestamp, "value"].
    $since = [math]::Floor([double] (Invoke-PromQuery $Prometheus "time()")[1])
    Log ("prometheus recreated; Prometheus time() = {0} ({1:u})" -f $since, [DateTimeOffset]::FromUnixTimeSeconds([long] $since).UtcDateTime)

    $step = "workload"
    Log "running scripts\observability-smoke.ps1 as the workload"
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "observability-smoke.ps1")
    $smokeCode = $LASTEXITCODE
    Check "workload: observability-smoke.ps1" ($smokeCode -eq 0) "exit $smokeCode"

    $step = "rule groups"
    $groups = @()
    try {
        Wait-Until "every rule evaluated" $TimeoutSeconds {
            $script:groups = @((Get-Prom "/api/v1/rules").groups)
            $rules = @($script:groups | ForEach-Object { $_.rules })
            $rules.Count -gt 0 -and @($rules | Where-Object { $_.health -eq "unknown" }).Count -eq 0
        } | Out-Null
    } catch { Log $_.Exception.Message }
    $loaded = @($groups | ForEach-Object { $_.name })
    $missing = @($ExpectedGroups | Where-Object { $loaded -notcontains $_ })
    Check "rule groups loaded" ($missing.Count -eq 0) ("loaded: {0}; missing: {1}" -f (($groups | ForEach-Object { "{0} ({1} rules, every {2} s)" -f $_.name, @($_.rules).Count, $_.interval }) -join ", "), $(if ($missing.Count) { $missing -join ", " } else { "none" }))
    $rules = @($groups | ForEach-Object { $_.rules })
    $unhealthy = @($rules | Where-Object { $_.health -ne "ok" -or $_.lastError })
    Check "every rule healthy" ($rules.Count -gt 0 -and $unhealthy.Count -eq 0) ("{0} rules; not ok: {1}" -f $rules.Count, $(if ($unhealthy.Count) { ($unhealthy | ForEach-Object { "{0} health={1} lastError={2}" -f $_.name, $_.health, $_.lastError }) -join "; " } else { "none" }))

    $step = "metric names"
    $recorded = @($rules | Where-Object { $_.type -eq "recording" } | ForEach-Object { $_.name } | Sort-Object -Unique)
    $sampled = @((Get-Prom ("/api/v1/label/__name__/values?start=" + $since)))
    $metadata = Get-Prom "/api/v1/metadata"
    $declared = @($metadata.PSObject.Properties | ForEach-Object { $_.Name })
    $referenced = @{}
    foreach ($r in $rules) {
        foreach ($n in (Get-SelectorNames (Get-Tree $r.query))) {
            if (-not $referenced.ContainsKey($n)) { $referenced[$n] = New-Object System.Collections.Generic.List[string] }
            $referenced[$n].Add($r.name)
        }
    }
    $recordingRefs = @($referenced.Keys | Where-Object { $_ -like "*:*" } | Sort-Object)
    $rawRefs = @($referenced.Keys | Where-Object { $_ -notlike "*:*" } | Sort-Object)
    $undefined = @($recordingRefs | Where-Object { $recorded -notcontains $_ })
    Check "every recording-rule name referenced is recorded" ($undefined.Count -eq 0) ("{0} referenced: {1}; not recorded: {2}" -f $recordingRefs.Count, ($recordingRefs -join ", "), $(if ($undefined.Count) { $undefined -join ", " } else { "none" }))
    $inSamples = @($rawRefs | Where-Object { $sampled -contains $_ })
    $onlyMetadata = @($rawRefs | Where-Object { $sampled -notcontains $_ -and $declared -contains (Get-FamilyName $_) })
    $absent = @($rawRefs | Where-Object { $sampled -notcontains $_ -and $declared -notcontains (Get-FamilyName $_) })
    Check "every raw metric name referenced exists" ($absent.Count -eq 0) ("{0} referenced, {1} with samples since {2}, {3} declared in metadata only; missing: {4}" -f $rawRefs.Count, $inSamples.Count, $since, $onlyMetadata.Count, $(if ($absent.Count) { ($absent | ForEach-Object { "{0} (in {1})" -f $_, ($referenced[$_] -join ", ") }) -join "; " } else { "none" }))
    Log ("names with samples: " + ($inSamples -join ", "))
    Log ("names declared in metadata only (created on first use): " + $(if ($onlyMetadata.Count) { ($onlyMetadata | ForEach-Object { "{0} (metadata family {1}; in {2})" -f $_, (Get-FamilyName $_), ($referenced[$_] -join ", ") }) -join "; " } else { "none" }))

    $step = "write routes"
    $uris = @(Invoke-PromQuery $Prometheus 'count by (uri) (http_server_requests_seconds_count{method="POST", uri=~"/v1/(deposits|transfers|payments)"})' | ForEach-Object { $_.metric.uri } | Sort-Object)
    $missingRoutes = @($WriteRoutes | Where-Object { $uris -notcontains $_ })
    Check "POST series for every write route" ($missingRoutes.Count -eq 0) ("uri values: {0}; missing: {1}" -f ($uris -join ", "), $(if ($missingRoutes.Count) { $missingRoutes -join ", " } else { "none" }))

    $step = "derived lag expression"
    $lagRule = @($rules | Where-Object { $_.name -eq "ledger:settlement_lag:partition" }) | Select-Object -First 1
    $same = $false
    if ($null -ne $lagRule) {
        $a = Get-Tree $lagRule.query | ConvertTo-Json -Depth 64 -Compress
        $b = Get-Tree (Get-DerivedLagExpr "settlement-worker" "ledger.payments.v1") | ConvertTo-Json -Depth 64 -Compress
        $same = $a -eq $b
    }
    Check "ledger:settlement_lag:partition parses to Get-DerivedLagExpr's tree" $same ("rule: {0}" -f $(if ($lagRule) { $lagRule.query } else { "not loaded" }))

    # The workload restarted the worker, whose first completed run can come an interval after its start (a lease
    # still held by the old process skips the first attempt). Drift and oldest-age alerts count only fresh runs.
    $step = "fresh reconciliation run"
    $fresh = @()
    try { Wait-Until "a fresh reconciliation run" $TimeoutSeconds { $script:fresh = @(Invoke-PromQuery $Prometheus 'ledger:reconciliation_fresh:bool == 1'); $script:fresh.Count -gt 0 } | Out-Null } catch { }
    Check "ledger:reconciliation_fresh:bool reports a fresh run" ($fresh.Count -gt 0) ("fresh instances: {0}" -f $(if ($fresh.Count) { ($fresh | ForEach-Object { $_.metric.instance }) -join ", " } else { "none" }))
    Start-Sleep -Seconds 15  # one scrape, one recording and one alert evaluation

    $step = "firing alerts"
    $firing =@((Get-Prom "/api/v1/alerts").alerts | Where-Object { $_.state -eq "firing" })
    $series = @(Invoke-PromQuery $Prometheus 'ALERTS{alertstate="firing"}')
    Log ("firing alerts (information): {0}" -f $firing.Count)
    foreach ($f in $firing) {
        $labels = ($f.labels.PSObject.Properties | Where-Object { $_.Name -ne "alertname" } | ForEach-Object { "{0}={1}" -f $_.Name, $_.Value }) -join ", "
        $hasSeries = @($series | Where-Object { $_.metric.alertname -eq $f.labels.alertname }).Count -gt 0
        Log ("  {0} {{{1}}} active since {2}, value {3}; ALERTS firing series: {4}" -f $f.labels.alertname, $labels, $f.activeAt, $f.value, $(if ($hasSeries) { "yes" } else { "no" }))
    }
    $step = "done"
}
catch {
    Check "rules-check aborted at step '$step'" $false $_.Exception.Message
}
$exitCode = Write-Summary ""
exit $exitCode
