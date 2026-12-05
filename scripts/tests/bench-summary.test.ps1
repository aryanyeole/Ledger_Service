# BUG-018's regression test: the cache benchmark's k6 summary export must carry the judged-only hit rate's parts
# (judged reads by X-Cache) and stale reads by account role (design doc sections 8.4, 8.7), read by
# Get-JudgedBreakdown (scripts/bench-validity.ps1) as the runner does.
# Needs Docker (grafana/k6:2.3.0) and Python; runs the self-test stub (infra/k6/selftest), never the real stack:
#   powershell -NoProfile -File scripts\tests\bench-summary.test.ps1      (exit 0 = all passed)
$ErrorActionPreference = "Stop"
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
. (Join-Path $repo "scripts\bench-validity.ps1")

$script:failures = 0
function Check([string] $name, [bool] $ok, [string] $detail) {
    if ($ok) { Write-Host "PASS $name" }
    else { Write-Host "FAIL $name : $detail"; $script:failures++ }
}

# An export from before the fix (T15, A-1, committed evidence) has none of the parts, and the breakdown says so.
$old = Get-Content (Join-Path $repo "docs\load-tests\raw\m5\A-1\k6-summary.json") -Raw | ConvertFrom-Json
$b = Get-JudgedBreakdown $old
Check "pre-fix export (T15 A-1): breakdown not recorded" ((-not $b.recorded) -and ($b.missing -contains "judged_reads{x_cache:hit}") -and ($b.missing -contains "stale_hit{role:customer}")) ($b | ConvertTo-Json -Compress -Depth 4)

# A self-test run of the current script against the stub in stale mode: X-Cache cycles hit/miss/bypass and every 7th
# balance read is 0.01 high, so stale reads of every class occur and the thresholds fail (k6 exit 99).
$port = 18082
$out = Join-Path ([IO.Path]::GetTempPath()) ("bench-summary-test-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $out | Out-Null
$env:MODE = "stale"
$stub = Start-Process python -ArgumentList (Join-Path $repo "infra\k6\selftest\stub_api.py"), "$port" -PassThru -NoNewWindow
Remove-Item Env:MODE
try {
    # Wait (bounded) until the stub accepts connections.
    $deadline = (Get-Date).AddSeconds(15)
    while ($true) {
        if ($stub.HasExited) { throw "the stub exited with $($stub.ExitCode)" }
        $tcp = New-Object Net.Sockets.TcpClient
        try { $tcp.Connect("127.0.0.1", $port); break } catch { if ((Get-Date) -gt $deadline) { throw "the stub isn't listening on $port after 15 s" } } finally { $tcp.Close() }
        Start-Sleep -Milliseconds 200
    }
    $k6Args = @("run", "--rm", "-v", "${repo}\infra\k6:/scripts:ro", "-v", "${out}:/out", "-e", "API_KEY=stub-key",
        "-e", "BASE_URL=http://host.docker.internal:$port", "-e", "VUS=2", "-e", "DURATION=15s", "grafana/k6:2.3.0",
        "run", "--quiet", "--summary-export", "/out/k6-summary.json", "/scripts/cache-benchmark.js")
    $k6 = Start-Process docker -ArgumentList $k6Args -NoNewWindow -Wait -PassThru `
        -RedirectStandardOutput (Join-Path $out "k6.txt") -RedirectStandardError (Join-Path $out "k6.err")
    $k6Exit = $k6.ExitCode
}
finally {
    taskkill /F /T /PID $stub.Id | Out-Null
}
Check "self-test: k6 exit 99 (stale thresholds failed, as designed)" ($k6Exit -eq 99) "k6 exit $k6Exit; see $out\k6.txt and k6.err"
$summary = Get-Content (Join-Path $out "k6-summary.json") -Raw | ConvertFrom-Json
$b = Get-JudgedBreakdown $summary
$shown = $b | ConvertTo-Json -Compress -Depth 4
Write-Host "breakdown: $shown"
Check "self-test: breakdown recorded in the export" ($b.recorded -eq $true) $shown
if ($b.recorded) {
    $x = $b.by_x_cache; $r = $b.by_role
    Check "self-test: judged reads by X-Cache add up (other = 0), each class seen" ($x.other -eq 0 -and $x.hit -gt 0 -and $x.miss -gt 0 -and $x.bypass -gt 0) $shown
    Check "self-test: judged-only hit rate = hit / judged reads" ($b.hit_rate -eq (Format-Ratio $x.hit $b.judged_reads)) $shown
    Check "self-test: judged reads by role add up, both roles seen" (($r.customer.judged_reads + $r.merchant.judged_reads) -eq $b.judged_reads -and $r.customer.judged_reads -gt 0 -and $r.merchant.judged_reads -gt 0) $shown
    Check "self-test: stale hits by role add up, some seen" (($r.customer.stale_hit + $r.merchant.stale_hit) -eq $b.stale_hit -and $b.stale_hit -gt 0) $shown
}
Write-Host "export and k6 output: $out"

if ($script:failures -gt 0) { Write-Host "$script:failures failed"; exit 1 }
Write-Host "all passed"
