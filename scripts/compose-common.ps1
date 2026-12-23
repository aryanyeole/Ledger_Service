# Helpers shared by scripts\exporter-smoke.ps1, scripts\observability-smoke.ps1, scripts\rules-check.ps1,
# scripts\check-dashboard.ps1 and scripts\drill-alert.ps1 (dot-sourced; set $SmokeName first).
# Nothing here prints a secret: API keys and the Grafana admin password stay in memory; only an API key's SHA-256
# reaches Compose.

$script:checks = New-Object System.Collections.Generic.List[object]

function Log([string] $message) { Write-Host ("[" + $SmokeName + "] " + $message) }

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

function Compose([string] $Step, [string[]] $Arguments, [switch] $AllowFailure) {
    return Invoke-Native $Step "docker" (@("compose") + $Arguments) -AllowFailure:$AllowFailure
}

function ContainerId([string] $service) {
    $id = (Compose "find the $service container" @("ps", "-a", "-q", $service)).Output | Select-Object -First 1
    if (-not $id) { throw "no container for $service" }
    return $id.Trim()
}

function New-ApiKey {
    $bytes = New-Object byte[] 24
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes).TrimEnd("=").Replace("+", "-").Replace("/", "_")
    $sha = [System.Security.Cryptography.SHA256]::Create()
    $hash = -join ($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($key)) | ForEach-Object { $_.ToString("x2") })
    return @{ Key = $key; Hash = $hash }
}

# Polls $condition every 500 ms until it returns something truthy (returned) or the timeout passes (throws).
function Wait-Until([string] $what, [int] $timeoutSeconds, [scriptblock] $condition) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $result = & $condition
        if ($result) { return $result }
        Start-Sleep -Milliseconds 500
    }
    throw "timed out after $timeoutSeconds s waiting for $what"
}

function Wait-Healthy([string] $service, [int] $timeoutSeconds) {
    $id = ContainerId $service
    Wait-Until "$service healthy" $timeoutSeconds {
        $status = (Invoke-Native "inspect $service" "docker" @("inspect", "--format", "{{.State.Health.Status}}", $id)).Output | Select-Object -First 1
        if ($status -eq "unhealthy") { throw "$service is unhealthy" }
        $status -eq "healthy"
    } | Out-Null
}

function Invoke-Api([string] $method, [string] $path, $body, [string] $key) {
    $headers = @{ "X-Api-Key" = $key }
    if ($method -eq "POST") { $headers["Idempotency-Key"] = [guid]::NewGuid().ToString() }
    $arguments = @{ Method = $method; Uri = ("http://127.0.0.1:8080" + $path); Headers = $headers; TimeoutSec = 15 }
    if ($null -ne $body) { $arguments["Body"] = ($body | ConvertTo-Json -Compress); $arguments["ContentType"] = "application/json" }
    return Invoke-RestMethod @arguments
}

# The derived consumer lag per partition (D-166; T11 records it as a rule): the group's lag where the exporter reports
# it >= 0, otherwise the topic's end offset - oldest offset, which is what the worker reads after resetting to earliest
# (D-081). Covers a partition with no commit (raw lag -1) and a topic the exporter skips (no commit on any partition).
function Get-DerivedLagExpr([string] $group, [string] $topic) {
    return ('max by (topic, partition) (kafka_consumergroup_lag{consumergroup="' + $group + '"} >= 0) or on (topic, partition) ' +
        '(kafka_topic_partition_current_offset{topic="' + $topic + '"} - kafka_topic_partition_oldest_offset{topic="' + $topic + '"})')
}

# Instant query against a Prometheus base URL; returns the result vector.
function Invoke-PromQuery([string] $base, [string] $promql) {
    $r = Invoke-RestMethod -TimeoutSec 15 ($base + "/api/v1/query?query=" + [uri]::EscapeDataString($promql))
    if ($r.status -ne "success") { throw "query failed: $promql" }
    return @($r.data.result)
}

# POST /api/v1/parse_query: the expression's syntax tree (rules-check and check-dashboard walk it for metric names).
function Get-Tree([string] $promql, [string] $base = $Prometheus) {
    $r = Invoke-RestMethod -TimeoutSec 15 -Method Post -Uri ($base + "/api/v1/parse_query") -Body @{ query = $promql }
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

# The metadata family a sample name belongs to (/api/v1/metadata lists families, not _total/_bucket/... samples).
function Get-FamilyName([string] $name) { return ($name -replace "_(total|bucket|count|sum|created)$", "") }

# GRAFANA_ADMIN_PASSWORD from the environment, else from .env at the repository root. Never printed.
function Get-GrafanaPassword {
    if (Test-Path "Env:GRAFANA_ADMIN_PASSWORD") { Log "Grafana admin password from environment"; return $env:GRAFANA_ADMIN_PASSWORD }
    $envFile = Join-Path (Split-Path -Parent $PSScriptRoot) ".env"
    if (-not (Test-Path $envFile)) { throw "set GRAFANA_ADMIN_PASSWORD in the environment or create .env" }
    $match = Select-String -Path $envFile -Pattern "^GRAFANA_ADMIN_PASSWORD=(.+)$" | Select-Object -First 1
    if ($null -eq $match) { throw "GRAFANA_ADMIN_PASSWORD is missing from .env" }
    Log "Grafana admin password from .env"
    return $match.Matches[0].Groups[1].Value
}

# A per-partition result as a hashtable partition -> long.
function Get-PartitionValues([string] $base, [string] $promql) {
    $map = @{}
    foreach ($s in (Invoke-PromQuery $base $promql)) { $map[[string]$s.metric.partition] = [long][double]$s.value[1] }
    return $map
}

function Format-Map($map) { return (($map.GetEnumerator() | Sort-Object Name | ForEach-Object { "p$($_.Name)=$($_.Value)" }) -join " ") }

function Same-Map($a, $b) {
    if ($a.Count -ne $b.Count) { return $false }
    foreach ($key in $a.Keys) { if (-not $b.ContainsKey($key) -or $a[$key] -ne $b[$key]) { return $false } }
    return $true
}

function Check([string] $name, [bool] $ok, [string] $detail) {
    $script:checks.Add([pscustomobject]@{ Check = $name; Result = $(if ($ok) { "PASS" } else { "FAIL" }); Detail = $detail })
    Log ("{0} {1}: {2}" -f $(if ($ok) { "PASS" } else { "FAIL" }), $name, $detail)
}

# Prints the summary table and returns the exit code: 0 when every check passed.
function Write-Summary([string] $footer) {
    Write-Host ""
    Write-Host "=== $SmokeName summary ==="
    $script:checks | Format-Table -AutoSize -Wrap | Out-String -Width 200 | Write-Host
    $failed = @($script:checks | Where-Object { $_.Result -ne "PASS" })
    Write-Host ("{0} checks, {1} failed{2}" -f $script:checks.Count, $failed.Count, $footer)
    return $(if ($failed.Count -eq 0 -and $script:checks.Count -gt 0) { 0 } else { 1 })
}

function Get-PngSize([string] $path) {
    $b = [IO.File]::ReadAllBytes($path)
    if ($b.Length -lt 24 -or $b[1] -ne 0x50 -or $b[2] -ne 0x4E -or $b[3] -ne 0x47) { return $null }
    $w = ([int]$b[16] -shl 24) -bor ([int]$b[17] -shl 16) -bor ([int]$b[18] -shl 8) -bor [int]$b[19]
    $h = ([int]$b[20] -shl 24) -bor ([int]$b[21] -shl 16) -bor ([int]$b[22] -shl 8) -bor [int]$b[23]
    return [pscustomobject]@{ Width = $w; Height = $h; Bytes = $b.Length }
}

# The Ledger overview dashboard (D-184) as the anonymous Viewer, screenshotted by headless Edge (or Chrome) in kiosk mode
# (T12's method; check-dashboard and drill-alert). $range is Grafana's time-range query, e.g. "from=now-15m&to=now" or
# "from=<epoch ms>&to=<epoch ms>". Returns the PNG's size, or $null when no PNG was written.
function Save-DashboardScreenshot([string] $path, [int] $width, [int] $height, [string] $range,
        [string] $grafanaBase = "http://127.0.0.1:3000", [string] $uid = "ledger-overview") {
    $browser = @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe", "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
        "$env:ProgramFiles\Google\Chrome\Application\chrome.exe", "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe") |
        Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $browser) { throw "no Edge or Chrome found for the screenshot" }
    $out = if ([IO.Path]::IsPathRooted($path)) { [IO.Path]::GetFullPath($path) } else { [IO.Path]::GetFullPath((Join-Path (Get-Location) $path)) }
    if (Test-Path $out) { Remove-Item $out }
    New-Item -ItemType Directory -Force (Split-Path -Parent $out) | Out-Null  # Edge writes nothing into a missing folder
    $profileDir = Join-Path ([IO.Path]::GetTempPath()) ("dashboard-shot-" + [guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory $profileDir | Out-Null
    $url = "$grafanaBase/d/$uid/ledger-overview?orgId=1&kiosk&$range"
    $browserArgs = @("--headless=new", "--disable-gpu", "--hide-scrollbars", "--no-first-run", "--no-default-browser-check",
        "--disable-extensions", ('"--user-data-dir=' + $profileDir + '"'), "--window-size=$width,$height",
        "--virtual-time-budget=20000", ('"--screenshot=' + $out + '"'), ('"' + $url + '"'))
    Log ("screenshot: {0} as the anonymous Viewer, {1}x{2}, {3}" -f (Split-Path -Leaf $browser), $width, $height, $url)
    $proc = Start-Process -FilePath $browser -ArgumentList $browserArgs -PassThru -WindowStyle Hidden
    if (-not $proc.WaitForExit(120000)) { Stop-Process -Id $proc.Id -Force; Log "the browser didn't exit within 120 s; stopped it" }
    Start-Sleep -Seconds 2  # let its child processes release the profile folder
    try { Remove-Item -Recurse -Force $profileDir } catch { Log ("temporary profile not removed: " + $profileDir) }
    if (Test-Path $out) { return (Get-PngSize $out) }
    return $null
}
