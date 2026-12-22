<#
.SYNOPSIS
Local smoke of Prometheus, Grafana and kafka-exporter in Compose (D-166, D-168). Not run in CI.

.DESCRIPTION
Run scripts\compose-smoke.ps1 first: it builds the images and starts ledger-api and settlement-worker.
1. promtool check config on infra/prometheus/prometheus.yml, through the pinned Prometheus image.
2. Generates a per-run API key (only its SHA-256 reaches Compose, as LEDGER_DEV_API_KEY_SHA256 in this process's
   environment, overriding .env; the key is never printed), recreates ledger-api with it, and starts prometheus,
   grafana and kafka-exporter (docker compose up -d --wait).
3. Every Prometheus target is up (/api/v1/targets); any that isn't is named with its last error.
4. Lag while the worker is dead: with the worker running, creates a customer and a merchant, deposits 100.00, transfers 1.00 and waits
   for the derived lag (D-166: the raw lag where >= 0, else end - oldest) to sum to 0. docker compose stop settlement-worker,
   authorizes N payments of 2.00 (only authorizes reach the topic while the worker is stopped), and the derived lag
   sums to N in Prometheus with kafka_consumergroup_members = 0. docker compose start settlement-worker: it
   returns to 0 and every payment reaches SETTLED. Partitions whose raw lag is -1 (no commit) are listed as information.
5. The series T11 and T12 build on exist (checked after step 4, since the worker's histograms are in memory and it
   restarted there).
6. Grafana: /api/health reports the database ok; as admin, the provisioned datasource uid "prometheus" exists with
   url http://prometheus:9090 and answers a query through Grafana's proxy; anonymous /api/search answers 200. The
   admin password comes from GRAFANA_ADMIN_PASSWORD in the environment, else from .env, and is never printed.
Leaves the stack up. Exit 0 when every check passed, 1 otherwise.

.EXAMPLE
.\scripts\observability-smoke.ps1
#>
param(
    [int] $Payments = 5,
    [int] $TimeoutSeconds = 90
)
$ErrorActionPreference = "Stop"
$SmokeName = "observability-smoke"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$PrometheusImage = "prom/prometheus:v3.13.7"
$Prometheus = "http://127.0.0.1:9090"
$Grafana = "http://127.0.0.1:3000"
$DerivedLag = Get-DerivedLagExpr "settlement-worker" "ledger.payments.v1"
$LagQuery = "sum($DerivedLag)"
$RawLag = 'kafka_consumergroup_lag{consumergroup="settlement-worker"}'
$MembersQuery = 'kafka_consumergroup_members{consumergroup="settlement-worker"}'
$Series = @(
    'ledger_build_info',
    'settlement_worker_build_info',
    'ledger_db_lock_wait_seconds_bucket',
    'settlement_lock_wait_seconds_bucket',
    'ledger_outbox_unpublished_rows{owned="true"}',
    'ledger_oldest_authorized_payment_age_seconds',
    'ledger_reconciliation_interval_seconds',
    'kafka_consumergroup_lag{consumergroup="settlement-worker"}'
)
[Console]::OutputEncoding = [Text.Encoding]::UTF8

function Get-GrafanaPassword {
    if (Test-Path "Env:GRAFANA_ADMIN_PASSWORD") { Log "Grafana admin password from environment"; return $env:GRAFANA_ADMIN_PASSWORD }
    $envFile = Join-Path $Root ".env"
    if (-not (Test-Path $envFile)) { throw "set GRAFANA_ADMIN_PASSWORD in the environment or create .env" }
    $match = Select-String -Path $envFile -Pattern "^GRAFANA_ADMIN_PASSWORD=(.+)$" | Select-Object -First 1
    if ($null -eq $match) { throw "GRAFANA_ADMIN_PASSWORD is missing from .env" }
    Log "Grafana admin password from .env"
    return $match.Matches[0].Groups[1].Value
}

# Instant query; returns the result vector (empty array when nothing matches).
function Query([string] $promql) {
    $r = Invoke-RestMethod -TimeoutSec 15 ($Prometheus + "/api/v1/query?query=" + [uri]::EscapeDataString($promql))
    if ($r.status -ne "success") { throw "query failed: $promql" }
    return @($r.data.result)
}

# The single value of a one-element result as a long, or $null when there is no series.
function Scalar([string] $promql) {
    $result = @(Query $promql)
    if ($result.Count -eq 0) { return $null }
    return [long][double]$result[0].value[1]
}

# The derived lag's sum and per-partition values, and (information) the partitions whose raw lag is -1 (no commit).
function Lag-Detail {
    $derived = Get-PartitionValues $Prometheus $DerivedLag
    $raw = Get-PartitionValues $Prometheus $RawLag
    $sum = ($derived.Values | Measure-Object -Sum).Sum
    $noCommit = @($raw.GetEnumerator() | Where-Object { $_.Value -eq -1 } | Sort-Object Name | ForEach-Object { "p$($_.Name)" })
    return ("derived sum={0} ({1}); raw lag -1 (no commit, information): {2}" -f $sum, (Format-Map $derived), $(if ($noCommit) { $noCommit -join " " } else { "none" }))
}

function Get-Targets { return @((Invoke-RestMethod -TimeoutSec 15 ($Prometheus + "/api/v1/targets?state=active")).data.activeTargets) }

function Format-Targets($targets) {
    return (($targets | Sort-Object { $_.labels.job } | ForEach-Object {
        $t = "$($_.labels.job)=$($_.health)"
        if ($_.health -ne "up" -and $_.lastError) { $t += " ($($_.lastError))" }
        $t
    }) -join "; ")
}

Push-Location $Root
$savedHash = [Environment]::GetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", "Process")
$workerStopped = $false
$step = "start"
try {
    $step = "promtool"
    $mount = (Resolve-Path (Join-Path $Root "infra\prometheus")).Path + ":/etc/prometheus:ro"
    $promtool = Invoke-Native "promtool check config" "docker" @("run", "--rm", "-v", $mount, "--entrypoint", "promtool", $PrometheusImage,
        "check", "config", "/etc/prometheus/prometheus.yml") -AllowFailure
    Check "promtool check config" ($promtool.Code -eq 0) ((($promtool.Output | Where-Object { $_.Trim() }) -join " ").Trim())

    $step = "preflight"
    $grafanaPassword = Get-GrafanaPassword
    $running = (Compose "list running services" @("ps", "--status", "running", "--services")).Output | ForEach-Object { $_.Trim() }
    foreach ($service in @("ledger-api", "settlement-worker")) {
        if ($running -notcontains $service) { throw "$service isn't running: run scripts\compose-smoke.ps1 first" }
    }

    $step = "start the observability services"
    $apiKey = New-ApiKey
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $apiKey.Hash, "Process")
    Log "per-run API key generated (only its SHA-256 reaches Compose)"
    Compose $step @("up", "-d", "--wait", "prometheus", "grafana", "kafka-exporter") | Out-Null
    Compose "recreate ledger-api with this run's key" @("up", "-d", "--force-recreate", "--no-deps", "ledger-api") | Out-Null
    Wait-Healthy "ledger-api" 240
    Log "prometheus, grafana and kafka-exporter healthy; ledger-api recreated and healthy"

    $step = "targets"
    $targets = @()
    try { Wait-Until "every target up" $TimeoutSeconds { $script:targets = @(Get-Targets); $script:targets.Count -ge 4 -and @($script:targets | Where-Object { $_.health -ne "up" }).Count -eq 0 } | Out-Null } catch { }
    $targets = @(Get-Targets)
    $down = @($targets | Where-Object { $_.health -ne "up" })
    Check "every Prometheus target up" ($targets.Count -eq 4 -and $down.Count -eq 0) ("{0} targets: {1}" -f $targets.Count, (Format-Targets $targets))

    $step = "baseline"
    $suffix = [guid]::NewGuid().ToString("N").Substring(0, 8)
    $customer = Invoke-Api "POST" "/v1/accounts" @{ name = "obs-customer-$suffix"; type = "CUSTOMER" } $apiKey.Key
    $merchant = Invoke-Api "POST" "/v1/accounts" @{ name = "obs-merchant-$suffix"; type = "MERCHANT" } $apiKey.Key
    Invoke-Api "POST" "/v1/deposits" @{ account_id = $customer.account_id; amount = "100.00" } $apiKey.Key | Out-Null
    # One transfer, so all three write routes the SLO rules read (D-170) have series for scripts\rules-check.ps1.
    Invoke-Api "POST" "/v1/transfers" @{ from_account_id = $customer.account_id; to_account_id = $merchant.account_id; amount = "1.00" } $apiKey.Key | Out-Null
    Log "derived lag (D-166): $DerivedLag"
    $baseline = $null
    try { Wait-Until "derived lag sum 0 with the worker running" $TimeoutSeconds { $script:baseline = Scalar $LagQuery; $null -ne $script:baseline -and $script:baseline -eq 0 } | Out-Null } catch { }
    Check "baseline derived lag 0 (worker running)" ($baseline -eq 0) (Lag-Detail)

    $step = "lag while the worker is stopped"
    Compose "stop the worker" @("stop", "settlement-worker") | Out-Null
    $workerStopped = $true
    $ids = @()
    for ($i = 0; $i -lt $Payments; $i++) {
        $p = Invoke-Api "POST" "/v1/payments" @{ customer_account_id = $customer.account_id; merchant_account_id = $merchant.account_id; amount = "2.00" } $apiKey.Key
        $ids += $p.payment_id
    }
    Log "worker stopped; authorized $Payments payments"
    $stoppedAt = Get-Date
    $lag = $null
    try { Wait-Until "derived lag sum $Payments" $TimeoutSeconds { $script:lag = Scalar $LagQuery; $null -ne $script:lag -and $script:lag -ge $Payments } | Out-Null } catch { }
    $members = Scalar $MembersQuery
    Check "derived lag sums to N with the worker stopped" ($lag -eq $Payments) ("expected {0}, after {1:N1} s; {2}" -f $Payments, ((Get-Date) - $stoppedAt).TotalSeconds, (Lag-Detail))
    Check "group has no members while stopped" ($members -eq 0) "$MembersQuery = $members"

    $step = "recovery"
    Compose "start the worker" @("start", "settlement-worker") | Out-Null
    $workerStopped = $false
    $startedAt = Get-Date
    $recovered = $null
    try { Wait-Until "derived lag sum 0 after the restart" $TimeoutSeconds { $script:recovered = Scalar $LagQuery; $null -ne $script:recovered -and $script:recovered -eq 0 } | Out-Null } catch { }
    Check "derived lag returns to 0 after the restart" ($recovered -eq 0) ("after {0:N1} s; {1}" -f ((Get-Date) - $startedAt).TotalSeconds, (Lag-Detail))
    $statuses = @{}
    try {
        Wait-Until "every payment SETTLED" $TimeoutSeconds {
            foreach ($id in $ids) { $script:statuses[$id] = (Invoke-Api "GET" "/v1/payments/$id" $null $apiKey.Key).status }
            @($script:statuses.Values | Where-Object { $_ -ne "SETTLED" }).Count -eq 0
        } | Out-Null
    }
    catch { }
    $settled = @($statuses.Values | Where-Object { $_ -eq "SETTLED" }).Count
    Check "payments reach SETTLED" ($settled -eq $Payments) ("{0}/{1} SETTLED" -f $settled, $Payments)

    $step = "series"
    foreach ($selector in $Series) {
        $count = 0
        try { Wait-Until "series $selector" 30 { $script:count = @(Query $selector).Count; $script:count -gt 0 } | Out-Null } catch { }
        Check "series $selector" ($count -gt 0) "$count series"
    }

    $step = "grafana"
    $health = Invoke-RestMethod -TimeoutSec 15 ($Grafana + "/api/health")
    Check "Grafana /api/health" ($health.database -eq "ok") ("database={0} version={1}" -f $health.database, $health.version)
    $auth = @{ Authorization = "Basic " + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("admin:" + $grafanaPassword)) }
    try {
        $ds = Invoke-RestMethod -TimeoutSec 15 -Headers $auth ($Grafana + "/api/datasources/uid/prometheus")
        Check "provisioned datasource uid prometheus" ($ds.uid -eq "prometheus" -and $ds.type -eq "prometheus" -and $ds.url -eq "http://prometheus:9090") ("uid={0} type={1} url={2} readOnly={3} isDefault={4}" -f $ds.uid, $ds.type, $ds.url, $ds.readOnly, $ds.isDefault)
        $proxied = Invoke-RestMethod -TimeoutSec 15 -Headers $auth ($Grafana + "/api/datasources/proxy/uid/prometheus/api/v1/query?query=up")
        Check "query through Grafana's datasource proxy" ($proxied.status -eq "success" -and @($proxied.data.result).Count -ge 4) ("up: {0} series" -f @($proxied.data.result).Count)
    }
    catch {
        $code = $(if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { "none" })
        Check "Grafana as admin" $false "HTTP $code"
    }
    try {
        $anon = Invoke-WebRequest -UseBasicParsing -TimeoutSec 15 ($Grafana + "/api/search")
        Check "anonymous /api/search (Viewer)" ($anon.StatusCode -eq 200) "HTTP $($anon.StatusCode)"
    }
    catch {
        $code = $(if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { "none" })
        Check "anonymous /api/search (Viewer)" $false "HTTP $code"
    }
}
catch {
    Check "smoke ($step)" $false $_.Exception.Message
}
finally {
    if ($workerStopped) {
        try { Compose "start the worker again" @("start", "settlement-worker") | Out-Null; Log "settlement-worker started again" }
        catch { Log "could not start settlement-worker again: $($_.Exception.Message)" }
    }
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $savedHash, "Process")
    Pop-Location
}

exit (Write-Summary "; the stack is left up")
