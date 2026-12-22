<#
.SYNOPSIS
Live check of the provisioned Ledger overview dashboard against the running Compose stack (D-184). Not run in CI.

.DESCRIPTION
scripts\check_dashboard_static.py checks the file; only a running Prometheus and Grafana show that its expressions
evaluate, that the names they read exist, and that Grafana serves the file as committed. Run scripts\compose-smoke.ps1
first (it builds the images and starts ledger-api and settlement-worker).
1. Recreates the grafana container (docker compose up -d --force-recreate --wait grafana; it has no volume, D-168), so
   it loads infra/grafana/dashboards/ledger-overview.json as it is in the working tree, and notes Prometheus's time().
2. Runs scripts\observability-smoke.ps1 as the workload (accounts, a deposit, a transfer, payments settled after a
   worker stop and start).
3. Every panel expression, and every template in docs/observability/measurements.md, evaluates through
   /api/v1/query without error, with $__rate_interval (W in a template) replaced by 1m. Expressions with an empty
   result are listed for information (a 5xx rate or a dead-letter total is empty on a healthy stack).
4. Every metric name those expressions reference, found by walking /api/v1/parse_query's tree as rules-check does:
   a recording-rule name (with a colon) must be recorded by a loaded rule; ALERTS needs a loaded alerting rule
   (Prometheus writes it); any other name must have a sample since step 1 (/api/v1/label/__name__/values?start=) or be
   declared in /api/v1/metadata (a labelled counter created on its first increment, D-125).
5. Grafana serves the committed file: /api/dashboards/uid/ledger-overview minus id and version equals the file, and
   the dashboard.grafana.app/v1beta1 resource's spec equals the file minus uid (its metadata.name), managed by
   classic file provisioning from /etc/grafana/dashboards/ledger-overview.json, with no failed conversion. JSON is
   compared with keys sorted; Grafana's bytes are decoded as UTF-8 (its responses carry no charset).
6. Saving is refused: as admin, meta.provisioned is true (Grafana sets it only while the provider's allowUiUpdates
   is false; canSave follows permissions and is true for an admin either way, so it's printed, not asserted),
   POST /api/dashboards/db with the title changed is refused, and Grafana still serves the committed file afterwards. The admin password comes from
   GRAFANA_ADMIN_PASSWORD in the environment, else from .env, and is never printed.
7. With -Screenshot <path>: the host's headless Edge (else Chrome) opens the dashboard as the anonymous Viewer in
   kiosk mode, with a fresh profile in a temporary folder that is removed afterwards, and writes a PNG.
Leaves the stack up. Exit 0 when every check passed, 1 otherwise.

.EXAMPLE
.\scripts\check-dashboard.ps1 -Screenshot docs\evidence\m6-dashboard.png
#>
param(
    [string] $Screenshot = "",
    [int] $ScreenshotWidth = 1920,
    [int] $ScreenshotHeight = 2560,
    [int] $TimeoutSeconds = 90
)
$ErrorActionPreference = "Stop"
$SmokeName = "check-dashboard"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Prometheus = "http://127.0.0.1:9090"
$Grafana = "http://127.0.0.1:3000"
$Uid = "ledger-overview"
$DashboardFile = Join-Path $Root "infra\grafana\dashboards\ledger-overview.json"
$MeasurementsFile = Join-Path $Root "docs\observability\measurements.md"
$SourcePath = "/etc/grafana/dashboards/ledger-overview.json"
$RateInterval = "1m"
$Utf8 = New-Object System.Text.UTF8Encoding $false
[Console]::OutputEncoding = [Text.Encoding]::UTF8

function Read-Utf8([string] $path) { return [IO.File]::ReadAllText($path, $Utf8) }

# One HTTP request that never throws on a status code: returns Status and the body decoded as UTF-8.
function Invoke-Http([string] $method, [string] $url, [hashtable] $headers = @{}, [string] $body = "", [string] $contentType = "application/json") {
    $req = [Net.HttpWebRequest]::Create($url)
    $req.Method = $method
    $req.Timeout = 15000
    foreach ($k in $headers.Keys) { $req.Headers[$k] = $headers[$k] }
    if ($body) {
        $req.ContentType = $contentType
        $bytes = $Utf8.GetBytes($body)
        $s = $req.GetRequestStream(); $s.Write($bytes, 0, $bytes.Length); $s.Close()
    }
    try { $resp = $req.GetResponse() }
    catch {
        $we = $_.Exception
        while ($null -ne $we -and $we -isnot [Net.WebException]) { $we = $we.InnerException }
        if ($null -eq $we -or $null -eq $we.Response) { throw }
        $resp = $we.Response
    }
    $reader = New-Object IO.StreamReader($resp.GetResponseStream(), $Utf8)
    $text = $reader.ReadToEnd(); $reader.Close()
    $code = [int] $resp.StatusCode; $resp.Close()
    return [pscustomobject]@{ Status = $code; Body = $text }
}
function Get-Json([string] $url, [hashtable] $headers = @{}) {
    $r = Invoke-Http "GET" $url $headers
    if ($r.Status -ne 200) { throw "GET $url -> HTTP $($r.Status)" }
    return ($r.Body | ConvertFrom-Json)
}
function Get-Prom([string] $path) {
    $r = Get-Json ($Prometheus + $path)
    if ($r.status -ne "success") { throw "GET $path failed" }
    return $r.data
}

# JSON text with object keys sorted, so two documents compare equal whatever order their keys came in.
function ConvertTo-CanonicalJson($node) {
    if ($null -eq $node) { return "null" }
    if ($node -is [System.Management.Automation.PSCustomObject]) {
        $parts = foreach ($p in @($node.PSObject.Properties | Sort-Object Name -CaseSensitive)) {
            (ConvertTo-Json -Compress $p.Name) + ":" + (ConvertTo-CanonicalJson $p.Value)
        }
        return "{" + (@($parts) -join ",") + "}"
    }
    if ($node -is [System.Array]) {
        $items = foreach ($x in $node) { ConvertTo-CanonicalJson $x }
        return "[" + (@($items) -join ",") + "]"
    }
    return (ConvertTo-Json -Compress $node)
}
# The paths at which two parsed JSON documents differ (at most $limit).
function Compare-Json($a, $b, [string] $path = "", [System.Collections.Generic.List[string]] $out = $null, [int] $limit = 12) {
    if ($null -eq $out) { $out = New-Object System.Collections.Generic.List[string] }
    if ($out.Count -ge $limit) { return $out }
    if ($a -is [System.Management.Automation.PSCustomObject] -and $b -is [System.Management.Automation.PSCustomObject]) {
        $keys = @(@($a.PSObject.Properties | ForEach-Object { $_.Name }) + @($b.PSObject.Properties | ForEach-Object { $_.Name }) | Sort-Object -Unique)
        foreach ($k in $keys) {
            $inA = $null -ne $a.PSObject.Properties[$k]; $inB = $null -ne $b.PSObject.Properties[$k]
            if (-not $inA) { $out.Add("$path/$k only in Grafana") }
            elseif (-not $inB) { $out.Add("$path/$k only in the file") }
            else { Compare-Json $a.$k $b.$k "$path/$k" $out $limit | Out-Null }
        }
    } elseif ($a -is [System.Array] -and $b -is [System.Array]) {
        if ($a.Count -ne $b.Count) { $out.Add("$path length $($a.Count) (file) vs $($b.Count) (Grafana)") }
        for ($i = 0; $i -lt [math]::Min($a.Count, $b.Count); $i++) { Compare-Json $a[$i] $b[$i] "$path[$i]" $out $limit | Out-Null }
    } elseif ((ConvertTo-CanonicalJson $a) -ne (ConvertTo-CanonicalJson $b)) {
        $out.Add("$path file=" + (ConvertTo-CanonicalJson $a) + " Grafana=" + (ConvertTo-CanonicalJson $b))
    }
    return $out
}
function Remove-Properties($node, [string[]] $names) {
    $copy = $node | ConvertTo-Json -Depth 100 | ConvertFrom-Json
    foreach ($n in $names) { $copy.PSObject.Properties.Remove($n) }
    return $copy
}
# The legacy API's dashboard, minus id and version, against the file: returns the differing paths (none = served as committed).
function Get-LegacyDiff($fileDash, [hashtable] $headers = @{}) {
    $legacy = Get-Json ($Grafana + "/api/dashboards/uid/" + $Uid) $headers
    $served = Remove-Properties $legacy.dashboard @("id", "version")
    return [pscustomobject]@{ Meta = $legacy.meta; Diff = @(Compare-Json $fileDash $served) }
}
# A PNG's width and height from its IHDR chunk.
function Get-PngSize([string] $path) {
    $b = [IO.File]::ReadAllBytes($path)
    if ($b.Length -lt 24 -or $b[1] -ne 0x50 -or $b[2] -ne 0x4E -or $b[3] -ne 0x47) { return $null }
    $w = ([int]$b[16] -shl 24) -bor ([int]$b[17] -shl 16) -bor ([int]$b[18] -shl 8) -bor [int]$b[19]
    $h = ([int]$b[20] -shl 24) -bor ([int]$b[21] -shl 16) -bor ([int]$b[22] -shl 8) -bor [int]$b[23]
    return [pscustomobject]@{ Width = $w; Height = $h; Bytes = $b.Length }
}

$exitCode = 1
$step = "read the committed files"
try {
    $fileText = Read-Utf8 $DashboardFile
    $fileDash = $fileText | ConvertFrom-Json
    $exprs = New-Object System.Collections.Generic.List[object]
    foreach ($p in $fileDash.panels) {
        foreach ($t in $p.targets) {
            $exprs.Add([pscustomobject]@{ Where = ("panel '{0}' {1}" -f $p.title, $t.refId); Expr = [string] $t.expr; Query = ([string] $t.expr).Replace('$__rate_interval', $RateInterval) })
        }
    }
    $panelExprCount = $exprs.Count
    $templateMatches = [regex]::Matches((Read-Utf8 $MeasurementsFile), '```promql\r?\n(.*?)```', [Text.RegularExpressions.RegexOptions]::Singleline)
    foreach ($m in $templateMatches) {
        $lines = @($m.Groups[1].Value.Trim() -split "\r?\n" | ForEach-Object { $_.Trim() })
        if ($lines[0] -notmatch '^#\s*template:\s*([A-Za-z0-9_]+)') { continue }
        $expr = ($lines | Select-Object -Skip 1) -join " "
        $exprs.Add([pscustomobject]@{ Where = "template " + $Matches[1]; Expr = $expr; Query = $expr.Replace("[W]", "[$RateInterval]") })
    }
    Log ("{0} panel expressions in {1} panels, {2} measurement templates" -f $panelExprCount, @($fileDash.panels).Count, ($exprs.Count - $panelExprCount))

    $step = "recreate grafana"
    Compose "recreate grafana" @("up", "-d", "--force-recreate", "--wait", "grafana") | Out-Null
    $since = [math]::Floor([double] (Invoke-PromQuery $Prometheus "time()")[1])
    Log ("grafana recreated; Prometheus time() = {0} ({1:u})" -f $since, [DateTimeOffset]::FromUnixTimeSeconds([long] $since).UtcDateTime)

    $step = "workload"
    Log "running scripts\observability-smoke.ps1 as the workload"
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "observability-smoke.ps1")
    $smokeCode = $LASTEXITCODE
    Check "workload: observability-smoke.ps1" ($smokeCode -eq 0) "exit $smokeCode"

    $step = "evaluate expressions"
    $failedEval = New-Object System.Collections.Generic.List[string]
    $empty = New-Object System.Collections.Generic.List[string]
    $notes = New-Object System.Collections.Generic.List[string]
    foreach ($e in $exprs) {
        $r = Invoke-Http "POST" ($Prometheus + "/api/v1/query") @{} ("query=" + [uri]::EscapeDataString($e.Query)) "application/x-www-form-urlencoded"
        $body = $null
        try { $body = $r.Body | ConvertFrom-Json } catch { }
        if ($r.Status -ne 200 -or $null -eq $body -or $body.status -ne "success") {
            $failedEval.Add(("{0}: HTTP {1} {2}" -f $e.Where, $r.Status, $(if ($body) { $body.error } else { $r.Body })))
            continue
        }
        $n = @($body.data.result).Count
        if ($body.data.resultType -eq "scalar") { $n = 1 }
        if ($n -eq 0) { $empty.Add($e.Where) }
        foreach ($w in @($body.warnings) + @($body.infos)) { if ($w) { $notes.Add(("{0}: {1}" -f $e.Where, $w)) } }
    }
    Check "every expression evaluates" ($failedEval.Count -eq 0) ("{0} expressions ({1} panel, {2} template), $RateInterval for the window; failed: {3}" -f $exprs.Count, $panelExprCount, ($exprs.Count - $panelExprCount), $(if ($failedEval.Count) { $failedEval -join "; " } else { "none" }))
    Log ("empty results (information): " + $(if ($empty.Count) { $empty -join "; " } else { "none" }))
    Log ("Prometheus warnings and infos (information): " + $(if ($notes.Count) { $notes -join "; " } else { "none" }))

    $step = "metric names"
    $rules = @((Get-Prom "/api/v1/rules").groups | ForEach-Object { $_.rules })
    $recorded = @($rules | Where-Object { $_.type -eq "recording" } | ForEach-Object { $_.name } | Sort-Object -Unique)
    $alerting = @($rules | Where-Object { $_.type -eq "alerting" })
    $sampled = @(Get-Prom ("/api/v1/label/__name__/values?start=" + $since))
    $declared = @((Get-Prom "/api/v1/metadata").PSObject.Properties | ForEach-Object { $_.Name })
    $referenced = @{}
    foreach ($e in $exprs) {
        foreach ($n in (Get-SelectorNames (Get-Tree $e.Query))) {
            if (-not $referenced.ContainsKey($n)) { $referenced[$n] = New-Object System.Collections.Generic.List[string] }
            $referenced[$n].Add($e.Where)
        }
    }
    $recordingRefs = @($referenced.Keys | Where-Object { $_ -like "*:*" } | Sort-Object)
    $rawRefs = @($referenced.Keys | Where-Object { $_ -notlike "*:*" -and $_ -ne "ALERTS" } | Sort-Object)
    $undefined = @($recordingRefs | Where-Object { $recorded -notcontains $_ })
    if ($referenced.ContainsKey("ALERTS") -and $alerting.Count -eq 0) { $undefined += "ALERTS (no alerting rule loaded)" }
    $inSamples = @($rawRefs | Where-Object { $sampled -contains $_ })
    $onlyMetadata = @($rawRefs | Where-Object { $sampled -notcontains $_ -and $declared -contains (Get-FamilyName $_) })
    $absent = @($rawRefs | Where-Object { $sampled -notcontains $_ -and $declared -notcontains (Get-FamilyName $_) })
    Check "every recording-rule name referenced is recorded" ($undefined.Count -eq 0) ("{0} referenced: {1}; ALERTS: {2} alerting rules loaded; not recorded: {3}" -f $recordingRefs.Count, ($recordingRefs -join ", "), $alerting.Count, $(if ($undefined.Count) { $undefined -join ", " } else { "none" }))
    Check "every raw metric name referenced exists" ($absent.Count -eq 0) ("{0} referenced, {1} with samples since {2}, {3} declared in metadata only; missing: {4}" -f $rawRefs.Count, $inSamples.Count, $since, $onlyMetadata.Count, $(if ($absent.Count) { ($absent | ForEach-Object { "{0} (in {1})" -f $_, ($referenced[$_] -join ", ") }) -join "; " } else { "none" }))
    Log ("names with samples: " + ($inSamples -join ", "))
    Log ("names declared in metadata only (created on first use): " + $(if ($onlyMetadata.Count) { ($onlyMetadata | ForEach-Object { "{0} (metadata family {1})" -f $_, (Get-FamilyName $_) }) -join "; " } else { "none" }))

    $step = "Grafana serves the committed file"
    $legacy = $null
    try { Wait-Until "Grafana serving $Uid" $TimeoutSeconds { (Invoke-Http "GET" ($Grafana + "/api/dashboards/uid/" + $Uid)).Status -eq 200 } | Out-Null } catch { }
    $legacy = Get-LegacyDiff $fileDash
    Check "legacy API serves the committed file" ($legacy.Diff.Count -eq 0) ("/api/dashboards/uid/{0} minus id, version vs the file: {1}" -f $Uid, $(if ($legacy.Diff.Count) { $legacy.Diff -join "; " } else { "identical (keys sorted)" }))
    $v1 = Get-Json ($Grafana + "/apis/dashboard.grafana.app/v1beta1/namespaces/default/dashboards/" + $Uid)
    $v1Diff = @(Compare-Json (Remove-Properties $fileDash @("uid")) $v1.spec)
    $ann = $v1.metadata.annotations
    $managed = $ann.'grafana.app/managedBy' -eq "classic-file-provisioning" -and $ann.'grafana.app/sourcePath' -eq $SourcePath
    $converted = $null -ne $v1.status -and $v1.status.conversion.failed -eq $false
    Check "v1beta1 API serves the committed file" ($v1Diff.Count -eq 0 -and $v1.metadata.name -eq $Uid -and $managed -and $converted) ("spec vs the file minus uid: {0}; name {1}; managedBy {2}, sourcePath {3}; conversion storedVersion {4}, failed {5}" -f $(if ($v1Diff.Count) { $v1Diff -join "; " } else { "identical (keys sorted)" }), $v1.metadata.name, $ann.'grafana.app/managedBy', $ann.'grafana.app/sourcePath', $v1.status.conversion.storedVersion, $v1.status.conversion.failed)

    $step = "saving is refused"
    $password = Get-GrafanaPassword
    $auth = @{ Authorization = "Basic " + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("admin:" + $password)) }
    $asAdmin = Get-LegacyDiff $fileDash $auth
    # Grafana sets meta.provisioned only while the provider's allowUiUpdates is false (true: provisioned false and an
    # admin's save succeeds, checked on 13.4.0 in T12). canSave and canEdit follow the user's permissions, so an admin
    # sees true either way; they're printed, not asserted.
    Check "as admin: meta.provisioned (allowUiUpdates false)" ($asAdmin.Meta.provisioned -eq $true) ("meta.provisioned {0}; canSave {1}, canEdit {2} (permissions, information)" -f $asAdmin.Meta.provisioned, $asAdmin.Meta.canSave, $asAdmin.Meta.canEdit)
    $probe = $fileText | ConvertFrom-Json
    $probe.title = $probe.title + " (save probe)"
    $saveBody = (@{ dashboard = $probe; overwrite = $true; message = "check-dashboard save probe" } | ConvertTo-Json -Depth 100 -Compress)
    $save = Invoke-Http "POST" ($Grafana + "/api/dashboards/db") $auth $saveBody
    $after = Get-LegacyDiff $fileDash
    Check "a save as admin is refused and the committed file still served" ($save.Status -ge 400 -and $after.Diff.Count -eq 0) ("POST /api/dashboards/db (title changed, overwrite): HTTP {0} {1}; afterwards: {2}" -f $save.Status, $save.Body, $(if ($after.Diff.Count) { $after.Diff -join "; " } else { "identical to the file" }))

    if ($Screenshot) {
        $step = "screenshot"
        $browser = @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe", "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
            "$env:ProgramFiles\Google\Chrome\Application\chrome.exe", "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe") |
            Where-Object { Test-Path $_ } | Select-Object -First 1
        if (-not $browser) { throw "no Edge or Chrome found for the screenshot" }
        $out = [IO.Path]::GetFullPath((Join-Path (Get-Location) $Screenshot))
        if (Test-Path $out) { Remove-Item $out }
        $profileDir = Join-Path ([IO.Path]::GetTempPath()) ("check-dashboard-" + [guid]::NewGuid().ToString("N"))
        New-Item -ItemType Directory $profileDir | Out-Null
        $url = "$Grafana/d/$Uid/ledger-overview?orgId=1&kiosk&from=now-15m&to=now"
        $browserArgs = @("--headless=new", "--disable-gpu", "--hide-scrollbars", "--no-first-run", "--no-default-browser-check",
            "--disable-extensions", ('"--user-data-dir=' + $profileDir + '"'), "--window-size=$ScreenshotWidth,$ScreenshotHeight",
            "--virtual-time-budget=20000", ('"--screenshot=' + $out + '"'), ('"' + $url + '"'))
        Log ("screenshot: {0} as the anonymous Viewer, {1}x{2}, {3}" -f (Split-Path -Leaf $browser), $ScreenshotWidth, $ScreenshotHeight, $url)
        $proc = Start-Process -FilePath $browser -ArgumentList $browserArgs -PassThru -WindowStyle Hidden
        if (-not $proc.WaitForExit(120000)) { Stop-Process -Id $proc.Id -Force; Log "the browser didn't exit within 120 s; stopped it" }
        Start-Sleep -Seconds 2  # let its child processes release the profile folder
        try { Remove-Item -Recurse -Force $profileDir } catch { Log ("temporary profile not removed: " + $profileDir) }
        $size = if (Test-Path $out) { Get-PngSize $out } else { $null }
        Check "screenshot written" ($null -ne $size -and $size.Width -eq $ScreenshotWidth) ("{0}: {1}" -f $Screenshot, $(if ($size) { "{0}x{1} PNG, {2} bytes" -f $size.Width, $size.Height, $size.Bytes } else { "missing or not a PNG" }))
    }
    $step = "done"
}
catch {
    Check "check-dashboard aborted at step '$step'" $false $_.Exception.Message
}
$exitCode = Write-Summary ""
exit $exitCode
