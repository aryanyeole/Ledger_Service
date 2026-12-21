<#
.SYNOPSIS
Local smoke of the Compose stack with ledger-api and settlement-worker (D-167). Not run in CI.

.DESCRIPTION
1. Builds both images with scripts\compose-build.ps1 (GIT_SHA from HEAD on a clean tree).
2. Generates a per-run API key; only its SHA-256 reaches Compose, as LEDGER_DEV_API_KEY_SHA256 in this process's
   environment (which overrides .env), and the key is never printed.
3. docker compose up -d --wait postgres kafka redis, then recreates ledger-api and settlement-worker, so their logs
   start with this build.
4. Waits for ledger-api to be healthy (liveness on the management port, D-160) and for the worker's worker_started.
5. Creates a customer and a merchant, deposits 100.00, authorizes 25.00 (no reserved cents, D-112) and waits until
   GET /v1/payments/{id} says SETTLED.
6. Every line of docker compose logs --no-log-prefix ledger-api settlement-worker parses as one JSON object with the
   D-156 keys (timestamp, level, service, version, correlation_id, event); on a clean tree version equals the GIT_SHA
   the images were built with.
7. docker compose stop settlement-worker: exit code 0, worker_stopped logged, within its stop_grace_period (37 s).
8. Prints a summary, then starts the worker again: the stack is left up.
Exit 0 when every check passed, 1 otherwise.

.EXAMPLE
.\scripts\compose-smoke.ps1
#>
param(
    [int] $HealthTimeoutSeconds = 240,
    [int] $SettleTimeoutSeconds = 60,
    [int] $WorkerGraceSeconds = 37
)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$ApiBase = "http://127.0.0.1:8080"
$RequiredKeys = @("timestamp", "level", "service", "version", "correlation_id", "event")
[Console]::OutputEncoding = [Text.Encoding]::UTF8

function Log([string] $message) { Write-Host ("[compose-smoke] " + $message) }

# Runs a native command without letting its stderr become a terminating error (Windows PowerShell 5.1 turns a
# 2>&1-captured stderr line into an ErrorRecord). Throws, naming the step, on a non-zero exit unless -AllowFailure.
function Invoke-Native([string] $Step, [string] $Exe, [string[]] $Arguments, [switch] $AllowFailure) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $out = @(& $Exe @Arguments 2>&1 | ForEach-Object { "$_" })
        $code = $LASTEXITCODE
    }
    finally { $ErrorActionPreference = $previous }
    if ($code -ne 0 -and -not $AllowFailure) {
        throw "$Step failed (exit $code): $(($out | Select-Object -Last 5) -join ' | ')"
    }
    return [pscustomobject]@{ Code = $code; Output = $out }
}

function Compose([string] $Step, [string[]] $Arguments) {
    return Invoke-Native $Step "docker" (@("compose") + $Arguments)
}

function New-ApiKey {
    $bytes = New-Object byte[] 24
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes).TrimEnd("=").Replace("+", "-").Replace("/", "_")
    $sha = [System.Security.Cryptography.SHA256]::Create()
    $hash = -join ($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($key)) | ForEach-Object { $_.ToString("x2") })
    return @{ Key = $key; Hash = $hash }
}

function ContainerId([string] $service) {
    $id = (Compose "find the $service container" @("ps", "-a", "-q", $service)).Output | Select-Object -First 1
    if (-not $id) { throw "no container for $service" }
    return $id.Trim()
}

# The service's log lines (docker compose logs --no-log-prefix), empty lines dropped.
function ServiceLines([string[]] $services) {
    return @((Compose "docker compose logs" (@("logs", "--no-log-prefix") + $services)).Output | Where-Object { $_.Trim() -ne "" })
}

# Parsed lines of one service; lines that don't parse are skipped here (the log check reports them).
function ServiceEvents([string] $service) {
    $events = @()
    foreach ($line in (ServiceLines @($service))) {
        try { $events += ($line | ConvertFrom-Json) } catch { }
    }
    return $events
}

function Wait-Until([string] $what, [int] $timeoutSeconds, [scriptblock] $condition) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $result = & $condition
        if ($result) { return $result }
        Start-Sleep -Milliseconds 500
    }
    throw "timed out after $timeoutSeconds s waiting for $what"
}

function Invoke-Api([string] $method, [string] $path, $body, [string] $key) {
    $headers = @{ "X-Api-Key" = $key }
    if ($method -eq "POST") { $headers["Idempotency-Key"] = [guid]::NewGuid().ToString() }
    $arguments = @{ Method = $method; Uri = ($ApiBase + $path); Headers = $headers; TimeoutSec = 15 }
    if ($null -ne $body) { $arguments["Body"] = ($body | ConvertTo-Json -Compress); $arguments["ContentType"] = "application/json" }
    return Invoke-RestMethod @arguments
}

$checks = New-Object System.Collections.Generic.List[object]
function Check([string] $name, [bool] $ok, [string] $detail) {
    $checks.Add([pscustomobject]@{ Check = $name; Result = $(if ($ok) { "PASS" } else { "FAIL" }); Detail = $detail })
    Log ("{0} {1}: {2}" -f $(if ($ok) { "PASS" } else { "FAIL" }), $name, $detail)
}

Push-Location $Root
$savedHash = [Environment]::GetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", "Process")
$step = "start"
try {
    $step = "API key"
    $apiKey = New-ApiKey
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $apiKey.Hash, "Process")
    Log "per-run API key generated (only its SHA-256 reaches Compose)"

    $step = "build"
    Log "building with scripts\compose-build.ps1"
    $sha = @(& (Join-Path $PSScriptRoot "compose-build.ps1"))[-1]
    if ($sha) { Log "images built with GIT_SHA=$sha" } else { Log "images built without GIT_SHA (dirty tree): the version check is skipped" }

    $step = "start infrastructure"
    Compose $step @("up", "-d", "--wait", "postgres", "kafka", "redis") | Out-Null
    $step = "start ledger-api and settlement-worker"
    $started = Get-Date
    Compose $step @("up", "-d", "--force-recreate", "--no-deps", "ledger-api", "settlement-worker") | Out-Null

    $step = "wait for ledger-api healthy"
    $apiId = ContainerId "ledger-api"
    Wait-Until "ledger-api healthy" $HealthTimeoutSeconds {
        $status = (Invoke-Native "inspect ledger-api" "docker" @("inspect", "--format", "{{.State.Health.Status}}", $apiId)).Output | Select-Object -First 1
        if ($status -eq "unhealthy") { throw "ledger-api is unhealthy" }
        $status -eq "healthy"
    } | Out-Null
    Check "ledger-api healthy" $true ("after {0:N0} s" -f ((Get-Date) - $started).TotalSeconds)

    $step = "wait for worker_started"
    $workerStarted = Wait-Until "the worker's worker_started" $HealthTimeoutSeconds {
        @(ServiceEvents "settlement-worker" | Where-Object { $_.event -eq "worker_started" }) | Select-Object -First 1
    }
    Check "worker_started" $true ("reconcile_interval_ms={0} reconcile_lease={1} reconcile_lock_ttl_ms={2} balance_invalidation={3}" -f `
        $workerStarted.reconcile_interval_ms, $workerStarted.reconcile_lease, $workerStarted.reconcile_lock_ttl_ms, $workerStarted.balance_invalidation)

    $step = "authorize a payment and wait for SETTLED"
    $suffix = [guid]::NewGuid().ToString("N").Substring(0, 8)
    $customer = Invoke-Api "POST" "/v1/accounts" @{ name = "smoke-customer-$suffix"; type = "CUSTOMER" } $apiKey.Key
    $merchant = Invoke-Api "POST" "/v1/accounts" @{ name = "smoke-merchant-$suffix"; type = "MERCHANT" } $apiKey.Key
    Invoke-Api "POST" "/v1/deposits" @{ account_id = $customer.account_id; amount = "100.00" } $apiKey.Key | Out-Null
    $payment = Invoke-Api "POST" "/v1/payments" @{ customer_account_id = $customer.account_id; merchant_account_id = $merchant.account_id; amount = "25.00" } $apiKey.Key
    Log ("payment {0} {1}" -f $payment.payment_id, $payment.status)
    $authorizedAt = Get-Date
    $final = Wait-Until "payment $($payment.payment_id) SETTLED" $SettleTimeoutSeconds {
        $current = Invoke-Api "GET" "/v1/payments/$($payment.payment_id)" $null $apiKey.Key
        if ($current.status -eq "FAILED") { throw "payment $($payment.payment_id) FAILED" }
        if ($current.status -eq "SETTLED") { $current }
    }
    Check "payment settled" ($final.status -eq "SETTLED") ("{0} SETTLED {1:N1} s after the authorize" -f $final.payment_id, ((Get-Date) - $authorizedAt).TotalSeconds)

    $step = "log contract"
    $lines = ServiceLines @("ledger-api", "settlement-worker")
    $bad = @(); $missing = @(); $wrongVersion = @(); $services = @{}
    foreach ($line in $lines) {
        try { $obj = $line | ConvertFrom-Json } catch { $bad += $line; continue }
        if ($obj -isnot [System.Management.Automation.PSCustomObject]) { $bad += $line; continue }
        $names = @($obj.PSObject.Properties | ForEach-Object { $_.Name })
        $absent = @($RequiredKeys | Where-Object { $names -notcontains $_ })
        if ($absent.Count -gt 0) { $missing += ("[" + ($absent -join ",") + "] " + $line); continue }
        $services[$obj.service] = 1 + [int] $services[$obj.service]
        if ($sha -and $obj.version -ne $sha) { $wrongVersion += $line }
    }
    Check "every line is JSON" ($bad.Count -eq 0) ("{0} lines, {1} not JSON objects{2}" -f $lines.Count, $bad.Count, $(if ($bad) { ": " + ($bad | Select-Object -First 3) -join " | " } else { "" }))
    Check "every line has the D-156 keys" ($missing.Count -eq 0) ("{0} missing{1}" -f $missing.Count, $(if ($missing) { ": " + ($missing | Select-Object -First 3) -join " | " } else { "" }))
    Check "lines per service" ($services.Count -eq 2) (($services.GetEnumerator() | Sort-Object Name | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join " ")
    if ($sha) {
        Check "version equals GIT_SHA" ($wrongVersion.Count -eq 0) ("version=$sha on every line; {0} differ{1}" -f $wrongVersion.Count, $(if ($wrongVersion) { ": " + ($wrongVersion | Select-Object -First 3) -join " | " } else { "" }))
    }
    else {
        Check "version equals GIT_SHA" $false "skipped: dirty tree, built without GIT_SHA"
    }

    $step = "stop the worker"
    $workerId = ContainerId "settlement-worker"
    $watch = [Diagnostics.Stopwatch]::StartNew()
    Compose $step @("stop", "settlement-worker") | Out-Null
    $watch.Stop()
    $exit = ((Invoke-Native "inspect the worker" "docker" @("inspect", "--format", "{{.State.ExitCode}}", $workerId)).Output | Select-Object -First 1).Trim()
    $stopped = @(ServiceEvents "settlement-worker" | Where-Object { $_.event -eq "worker_stopped" }) | Select-Object -Last 1
    Check "worker exit code 0" ($exit -eq "0") "exit code $exit"
    Check "worker_stopped logged" ($null -ne $stopped) $(if ($stopped) { "reason=$($stopped.reason) at $($stopped.timestamp)" } else { "none" })
    Check "worker stopped within its grace period" ($watch.Elapsed.TotalSeconds -lt $WorkerGraceSeconds) ("{0:N1} s (stop_grace_period {1} s)" -f $watch.Elapsed.TotalSeconds, $WorkerGraceSeconds)
}
catch {
    Check "smoke ($step)" $false $_.Exception.Message
}
finally {
    $step = "restart the worker"
    try {
        Compose $step @("start", "settlement-worker") | Out-Null
        Log "settlement-worker started again: the stack is left up"
    }
    catch { Log "could not start settlement-worker again: $($_.Exception.Message)" }
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $savedHash, "Process")
    Pop-Location
}

Write-Host ""
Write-Host "=== compose-smoke summary ==="
$checks | Format-Table -AutoSize -Wrap | Out-String -Width 200 | Write-Host
$failed = @($checks | Where-Object { $_.Result -ne "PASS" })
Write-Host ("{0} checks, {1} failed; GIT_SHA={2}" -f $checks.Count, $failed.Count, $(if ($sha) { $sha } else { "(none)" }))
exit $(if ($failed.Count -eq 0) { 0 } else { 1 })
