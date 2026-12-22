<#
.SYNOPSIS
One payment's correlation id traced through the Compose stack: API -> outbox -> Kafka -> worker -> DB (D-172). Not run
in CI; tests/e2e/test_correlation_trace.py keeps the same links true on every CI run.

.DESCRIPTION
Run scripts\compose-smoke.ps1 first, on a clean working tree, so the images carry git rev-parse --short=12 HEAD as
GIT_SHA (D-167).
1. Generates a UUID and prints it first. Generates a per-run API key (only its SHA-256 reaches Compose, as
   LEDGER_DEV_API_KEY_SHA256 in this process's environment, overriding .env; the key is never printed) and recreates
   ledger-api with it.
2. Creates a customer and a merchant, deposits 100.00, authorizes one payment of 25.00 with X-Correlation-Id set to
   the UUID (the response must echo it), and waits until the payment is SETTLED.
   Before authorizing, reads the customer's balance until X-Cache is hit or miss (at most 20 s), so the gateway's lazy
   first Redis connect has happened (bench-cache's warm-up).
3. Prints every line of docker compose logs ledger-api settlement-worker whose correlation_id equals the UUID,
   parsed as JSON and sorted by timestamp, then each service's version next to HEAD's 12-character sha.
4. Prints the Kafka record at the partition and offset of the relay's outbox_published line for payment.authorized,
   read with kafka-console-consumer (print.headers=true) inside the kafka container.
5. Prints the payment's transactions rows and their correlation_id (psql inside the postgres container, in a
   read-only session; the user comes from the container's own environment).
Writes the trace to docs\evidence\m6-correlation-trace.txt (UTF-8, LF). Leaves the stack up. Exit 0 when every
check passed, 1 otherwise.

.EXAMPLE
.\scripts\trace-correlation.ps1
#>
param(
    [int] $TimeoutSeconds = 60,
    [string] $OutFile = ""
)
$ErrorActionPreference = "Stop"
$SmokeName = "trace-correlation"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
if (-not $OutFile) { $OutFile = Join-Path $Root "docs\evidence\m6-correlation-trace.txt" }
$Topic = "ledger.payments.v1"
$KafkaInternal = "localhost:29092"
$Utf8 = New-Object System.Text.UTF8Encoding $false
$trace = New-Object System.Collections.Generic.List[string]

function Write-Trace([string] $line) { $script:trace.Add($line); Write-Host $line }

function Post-Payment([hashtable] $body, [string] $key, [string] $correlationId) {
    $headers = @{ "X-Api-Key" = $key; "Idempotency-Key" = [guid]::NewGuid().ToString(); "X-Correlation-Id" = $correlationId }
    $response = Invoke-WebRequest -UseBasicParsing -Method POST -Uri "http://127.0.0.1:8080/v1/payments" -Headers $headers `
        -Body ($body | ConvertTo-Json -Compress) -ContentType "application/json" -TimeoutSec 15
    # Decoded as UTF-8 from the bytes: Windows PowerShell reads a charset-less JSON body as ISO-8859-1.
    $text = [Text.Encoding]::UTF8.GetString($response.RawContentStream.ToArray())
    return [pscustomobject]@{ Status = [int]$response.StatusCode; Echo = $response.Headers["X-Correlation-Id"]; Body = ($text | ConvertFrom-Json) }
}

# Every log line of both services carrying exactly this correlation id, parsed, with its raw text, sorted by timestamp
# (both services write D-097's fixed-width UTC form, so text order is time order).
function Get-TraceLines([string] $id) {
    $raw = (Compose "docker compose logs" @("logs", "--no-log-prefix", "ledger-api", "settlement-worker")).Output
    $found = @()
    foreach ($line in $raw) {
        $text = $line.Trim()
        if (-not $text.StartsWith("{") -or $text.IndexOf($id) -lt 0) { continue }
        try { $parsed = $text | ConvertFrom-Json } catch { continue }
        if ($parsed.correlation_id -eq $id) { $found += [pscustomobject]@{ Line = $parsed; Text = $text } }
    }
    return @($found | Sort-Object { $_.Line.timestamp })
}

Push-Location $Root
$savedHash = [Environment]::GetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", "Process")
$step = "start"
try {
    $correlationId = [guid]::NewGuid().ToString()
    Write-Trace "correlation id: $correlationId"

    $step = "preflight"
    $sha = ((Invoke-Native "git rev-parse" "git" @("rev-parse", "--short=12", "HEAD")).Output | Select-Object -First 1).Trim()
    $dirty = @((Invoke-Native "git status" "git" @("status", "--porcelain")).Output | Where-Object { $_.Trim() })
    $running = (Compose "list running services" @("ps", "--status", "running", "--services")).Output | ForEach-Object { $_.Trim() }
    foreach ($service in @("ledger-api", "settlement-worker", "kafka", "postgres")) {
        if ($running -notcontains $service) { throw "$service isn't running: run scripts\compose-smoke.ps1 first" }
    }
    Write-Trace ("HEAD: {0} (working tree clean at start: {1})" -f $sha, $(if ($dirty.Count -eq 0) { "yes" } else { "no, $($dirty.Count) change(s)" }))
    Write-Trace ("run at: {0:yyyy-MM-ddTHH:mm:ssZ}" -f [DateTime]::UtcNow)
    Check "working tree clean at start" ($dirty.Count -eq 0) "$($dirty.Count) uncommitted change(s)"

    $step = "recreate ledger-api with this run's key"
    $apiKey = New-ApiKey
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $apiKey.Hash, "Process")
    Log "per-run API key generated (only its SHA-256 reaches Compose)"
    Compose $step @("up", "-d", "--force-recreate", "--no-deps", "ledger-api") | Out-Null
    Wait-Healthy "ledger-api" 240

    $step = "authorize"
    $suffix = [guid]::NewGuid().ToString("N").Substring(0, 8)
    $customer = Invoke-Api "POST" "/v1/accounts" @{ name = "trace-customer-$suffix"; type = "CUSTOMER" } $apiKey.Key
    $merchant = Invoke-Api "POST" "/v1/accounts" @{ name = "trace-merchant-$suffix"; type = "MERCHANT" } $apiKey.Key
    Invoke-Api "POST" "/v1/deposits" @{ account_id = $customer.account_id; amount = "100.00" } $apiKey.Key | Out-Null
    # The gateway connects to Redis on first use, and that first connect can fail; the bypass window then skips
    # invalidations too (known: docs/bugs.md, bench-cache's warm-up). Warm it as bench-cache does, so the traced
    # payment's lines are about the payment: read a balance until X-Cache is hit or miss, at most 20 s.
    $step = "warm the Redis gateway"
    try {
        Wait-Until "X-Cache hit or miss" 20 {
            $r = Invoke-WebRequest -UseBasicParsing -Uri ("http://127.0.0.1:8080/v1/accounts/{0}/balance" -f $customer.account_id) `
                -Headers @{ "X-Api-Key" = $apiKey.Key } -TimeoutSec 15
            @("hit", "miss") -contains $r.Headers["X-Cache"]
        } | Out-Null
        Log "Redis gateway warm (X-Cache hit or miss)"
    } catch { Log "Redis gateway not warm after 20 s: the trace may show an invalidation warning" }
    $step = "authorize"
    $created = Post-Payment @{ customer_account_id = $customer.account_id; merchant_account_id = $merchant.account_id; amount = "25.00" } `
        $apiKey.Key $correlationId
    $payment = $created.Body.payment_id
    Check "POST /v1/payments 201, X-Correlation-Id echoed" ($created.Status -eq 201 -and $created.Echo -eq $correlationId) `
        ("status {0}, echoed {1}" -f $created.Status, $created.Echo)

    $step = "wait for SETTLED"
    $status = $null
    try {
        Wait-Until "payment $payment SETTLED" $TimeoutSeconds {
            $script:status = (Invoke-Api "GET" "/v1/payments/$payment" $null $apiKey.Key).status
            $script:status -eq "SETTLED"
        } | Out-Null
    } catch { }
    Write-Trace "payment: $payment  status: $status"
    Check "payment SETTLED" ($status -eq "SETTLED") "status $status"

    $step = "log lines"
    $lines = @()
    try {
        Wait-Until "both services' lines for the payment" $TimeoutSeconds {
            $script:lines = Get-TraceLines $correlationId
            @($script:lines | Where-Object { $_.Line.event -eq "payment_settled" }).Count -ge 1 -and
                @($script:lines | Where-Object { $_.Line.event -eq "outbox_published" }).Count -ge 2
        } | Out-Null
    } catch { $lines = Get-TraceLines $correlationId }
    Write-Trace ""
    Write-Trace "=== 1. docker compose logs ledger-api settlement-worker: lines with correlation_id = $correlationId, by timestamp ==="
    foreach ($l in $lines) { Write-Trace $l.Text }
    Write-Trace ""
    Write-Trace "=== versions: each service's version field next to git rev-parse --short=12 HEAD ==="
    foreach ($service in @("ledger-api", "settlement-worker")) {
        $own = @($lines | Where-Object { $_.Line.service -eq $service })
        $versions = @($own | ForEach-Object { $_.Line.version } | Sort-Object -Unique)
        $match = ($own.Count -gt 0 -and $versions.Count -eq 1 -and $versions[0] -eq $sha)
        Write-Trace ("{0,-18} {1,2} lines  version {2}  HEAD {3}  {4}" -f $service, $own.Count, ($versions -join ","), $sha, $(if ($match) { "match" } else { "MISMATCH" }))
        Check "$service lines carry version = HEAD" $match ("{0} lines, versions {1}, HEAD {2}" -f $own.Count, ($versions -join ","), $sha)
    }

    $step = "Kafka record"
    $published = @($lines | Where-Object { $_.Line.event -eq "outbox_published" -and $_.Line.event_type -eq "payment.authorized" })
    Check "one outbox_published line for payment.authorized" ($published.Count -eq 1) "$($published.Count) lines"
    $settled = @($lines | Where-Object { $_.Line.event -eq "payment_settled" })
    $called = @($lines | Where-Object { $_.Line.event -eq "processor_called" })
    if ($published.Count -eq 1) {
        $p = $published[0].Line
        Check "worker lines at the relay's coordinates" (
            $settled.Count -eq 1 -and $called.Count -eq 1 -and
            $settled[0].Line.event_id -eq $p.event_id -and $settled[0].Line.payment_id -eq $payment -and
            "$($settled[0].Line.topic)/$($settled[0].Line.partition)/$($settled[0].Line.offset)" -eq "$($p.topic)/$($p.partition)/$($p.offset)" -and
            "$($called[0].Line.topic)/$($called[0].Line.partition)/$($called[0].Line.offset)" -eq "$($p.topic)/$($p.partition)/$($p.offset)"
        ) ("relay {0}/{1}/{2} event {3}" -f $p.topic, $p.partition, $p.offset, $p.event_id)
        $record = Compose $step @("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", $KafkaInternal,
            "--topic", $p.topic, "--partition", "$($p.partition)", "--offset", "$($p.offset)", "--max-messages", "1", "--timeout-ms", "15000",
            "--formatter-property", "print.partition=true", "--formatter-property", "print.offset=true",
            "--formatter-property", "print.headers=true", "--formatter-property", "print.key=true") -AllowFailure
        Write-Trace ""
        Write-Trace ("=== 2. Kafka record at {0} partition {1} offset {2} (kafka-console-consumer, print.headers=true) ===" -f $p.topic, $p.partition, $p.offset)
        foreach ($r in $record.Output) { if ($r.Trim()) { Write-Trace $r } }
        $value = @($record.Output | Where-Object { $_.IndexOf("{") -ge 0 } | Select-Object -First 1)
        $envelope = $null
        if ($value.Count -eq 1) { $envelope = $value[0].Substring($value[0].IndexOf("{")) | ConvertFrom-Json }
        Check "record: header and envelope correlation_id, event_id, key" (
            $value.Count -eq 1 -and $value[0].Contains("correlation_id:$correlationId") -and $null -ne $envelope -and
            $envelope.correlation_id -eq $correlationId -and $envelope.event_id -eq $p.event_id -and $value[0].Contains("`t$payment`t")
        ) ("partition {0} offset {1}" -f $p.partition, $p.offset)
    }

    $step = "transactions rows"
    $sql = "SET default_transaction_read_only = on;`nSELECT id, kind, reference, correlation_id, created_at FROM transactions WHERE reference = '$payment' ORDER BY id;`n"
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try { $rows = @($sql | & docker compose exec -T postgres sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB' 2>&1 | ForEach-Object { "$_" }); $code = $LASTEXITCODE }
    finally { $ErrorActionPreference = $previous }
    Write-Trace ""
    Write-Trace "=== 3. transactions rows for payment $payment (psql, read-only session) ==="
    foreach ($r in $rows) { if ($r.Trim()) { Write-Trace $r } }
    $authorizeRow = @($rows | Where-Object { $_ -match "PAYMENT_AUTHORIZE" -and $_.Contains($correlationId) })
    $settleRow = @($rows | Where-Object { $_ -match "PAYMENT_SETTLE" -and $_.Contains($correlationId) })
    $settleId = if ($settled.Count -eq 1) { "$($settled[0].Line.transaction_id)" } else { "" }
    Check "two rows carry the id; the settle row is the worker's transaction_id" (
        $code -eq 0 -and $authorizeRow.Count -eq 1 -and $settleRow.Count -eq 1 -and $settleId -and $settleRow[0].Trim().StartsWith("$settleId ")
    ) ("psql exit {0}; payment_settled transaction_id {1}" -f $code, $settleId)
}
catch {
    Check "trace ($step)" $false $_.Exception.Message
}
finally {
    [Environment]::SetEnvironmentVariable("LEDGER_DEV_API_KEY_SHA256", $savedHash, "Process")
    Pop-Location
}

Write-Trace ""
Write-Trace "=== checks ==="
foreach ($c in $script:checks) { Write-Trace ("{0} {1}: {2}" -f $c.Result, $c.Check, $c.Detail) }
[IO.File]::WriteAllText($OutFile, (($trace -join "`n") + "`n"), $Utf8)
Log "trace written to $OutFile"
exit (Write-Summary "; the stack is left up")
