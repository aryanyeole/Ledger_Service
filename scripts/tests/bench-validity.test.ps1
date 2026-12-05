# Tests for the cache benchmark's invalidation validity rule (scripts/bench-validity.ps1). No dependencies:
#   powershell -NoProfile -File scripts\tests\bench-validity.test.ps1      (exit 0 = all passed)
$ErrorActionPreference = "Stop"
. (Join-Path (Split-Path -Parent $PSScriptRoot) "bench-validity.ps1")

$script:failures = 0
function Check([string] $name, [bool] $ok, [string] $detail) {
    if ($ok) { Write-Host "PASS $name" }
    else { Write-Host "FAIL $name : $detail"; $script:failures++ }
}
function Show($verdict) { return ("reasons=[" + ($verdict.reasons -join "; ") + "] report=" + ($verdict.report | ConvertTo-Json -Compress -Depth 4)) }

# BUG-017: T15 first set, run A-1, as recorded. 13 API invalidations failed during k6 setup (the gateway's lazy first
# connect); the worker's 1920 all succeeded. The mode ran as configured, so the run is valid and the failures reported.
$a1 = (Get-Content (Join-Path $PSScriptRoot "fixtures\bug-017-A-1-counters.json") -Raw | ConvertFrom-Json).delta
$v = Get-InvalidationVerdict "A" $a1.'worker.settlement_balance_invalidations_total.sent' $a1.'worker.settlement_balance_invalidations_total.failed' `
    $a1.'api.ledger.balance.cache.invalidation.sent' $a1.'api.ledger.balance.cache.invalidation.failed'
Check "BUG-017 A-1: partial API failures leave the run valid" ($v.reasons.Count -eq 0) (Show $v)
Check "BUG-017 A-1: API failures reported as count and ratio" ($v.report.api.failed -eq 13 -and $v.report.api.sent -eq 3331 -and $v.report.api.failed_ratio -eq "0.0039") (Show $v)
Check "BUG-017 A-1: worker reported" ($v.report.worker.sent -eq 1920 -and $v.report.worker.failed -eq 0 -and $v.report.worker.failed_ratio -eq "0.0000") (Show $v)

# T14 smoke 4 (localhost -> ::1): every worker invalidation failed. Misconfiguration, still invalid.
$v = Get-InvalidationVerdict "A" 0 117 672 0
Check "A: every worker invalidation failed -> invalid" ($v.reasons.Count -eq 1 -and $v.reasons[0] -like "*every one of the worker's 117 invalidations failed*") (Show $v)

$v = Get-InvalidationVerdict "A" 400 0 0 0
Check "A: the API attempted none -> invalid" ($v.reasons.Count -eq 1 -and $v.reasons[0] -like "*the API sent no invalidations*") (Show $v)

$v = Get-InvalidationVerdict "A" 400 0 0 25
Check "A: every API invalidation failed -> invalid" ($v.reasons.Count -eq 1 -and $v.reasons[0] -like "*every one of the API's 25 invalidations failed*") (Show $v)

# C: the runner passes the counters outside the outage window (pre-outage + post-recovery segments).
$v = Get-InvalidationVerdict "C-paused" 1500 40 2400 90
Check "C outside the outage: partial failures leave the run valid" ($v.reasons.Count -eq 0 -and $v.report.worker.failed -eq 40 -and $v.report.api.failed -eq 90) (Show $v)

$v = Get-InvalidationVerdict "C-stopped" 0 0 2400 0
Check "C outside the outage: the worker attempted none -> invalid" ($v.reasons.Count -eq 1 -and $v.reasons[0] -like "*the worker sent no invalidations*") (Show $v)

# B: unchanged, any invalidation at all means the mode didn't run TTL-only.
$v = Get-InvalidationVerdict "B" 0 0 0 0
Check "B: no invalidations -> valid" ($v.reasons.Count -eq 0) (Show $v)
$v = Get-InvalidationVerdict "B" 0 0 1 0
Check "B: any invalidation -> invalid" ($v.reasons.Count -eq 1 -and $v.reasons[0] -like "*TTL-only*") (Show $v)

if ($script:failures -gt 0) { Write-Host "$script:failures failed"; exit 1 }
Write-Host "all passed"
