# The cache benchmark's invalidation validity rule (D-146, BUG-017) and its judged-read breakdown (BUG-018),
# dot-sourced by bench-cache.ps1 and the tests in scripts\tests.

# A ratio as a 4-dp string, rounded HALF_EVEN; null when the denominator is 0.
function Format-Ratio($numerator, $denominator) {
    if ([decimal] $denominator -eq 0) { return $null }
    return ([Math]::Round(([decimal] $numerator / [decimal] $denominator), 4, [MidpointRounding]::ToEven)).ToString("0.0000", [Globalization.CultureInfo]::InvariantCulture)
}

function Format-FailedRatio($sent, $failed) {
    return Format-Ratio $failed ([decimal] $sent + [decimal] $failed)
}

# A k6 --summary-export metric's count, or null if the export doesn't have it. A tagged sub-metric is written only
# when a threshold references it (BUG-018), so a missing one means the script didn't declare it.
function Get-ExportCount($Summary, [string] $Metric) {
    $m = $Summary.metrics.$Metric
    if ($null -eq $m) { return $null }
    return [decimal] $m.count
}

# Design doc sections 8.4 and 8.7 from the k6 export: the judged-only hit rate (hits / judged reads; judged reads are balance
# GETs that returned 200) and stale reads by account role. infra/k6/cache-benchmark.js tags judged_reads and the stale
# counters with x_cache and role, and declares the sub-metrics read here as report-only thresholds (count>=0), which
# is what makes --summary-export keep them. recorded = false if any is missing (an export from before BUG-018's fix).
function Get-JudgedBreakdown($Summary) {
    $names = [ordered]@{
        judged = "judged_reads"; hit = "judged_reads{x_cache:hit}"; miss = "judged_reads{x_cache:miss}"; bypass = "judged_reads{x_cache:bypass}"
        judged_customer = "judged_reads{role:customer}"; judged_merchant = "judged_reads{role:merchant}"
        stale_hit = "stale_hit"; stale_hit_customer = "stale_hit{role:customer}"; stale_hit_merchant = "stale_hit{role:merchant}"
    }
    $c = [ordered]@{}
    $missing = @()
    foreach ($key in $names.Keys) {
        $c[$key] = Get-ExportCount $Summary $names[$key]
        if ($null -eq $c[$key]) { $missing += $names[$key] }
    }
    if ($missing.Count -gt 0) { return [ordered]@{ recorded = $false; missing = $missing } }
    return [ordered]@{
        recorded = $true
        judged_reads = $c.judged
        by_x_cache = [ordered]@{ hit = $c.hit; miss = $c.miss; bypass = $c.bypass; other = $c.judged - $c.hit - $c.miss - $c.bypass }
        hit_rate = (Format-Ratio $c.hit $c.judged)
        by_role = [ordered]@{
            customer = [ordered]@{ judged_reads = $c.judged_customer; stale_hit = $c.stale_hit_customer }
            merchant = [ordered]@{ judged_reads = $c.judged_merchant; stale_hit = $c.stale_hit_merchant }
        }
        stale_hit = $c.stale_hit
    }
}

# Did the mode really run as configured? Judged from both services' invalidation counters: over the whole run in A
# and B; outside the outage window (pre-outage + post-recovery segments, as the runner passes them) in C.
#   A, C: invalid only if a service sent none, i.e. it attempted none or every attempt failed (misconfiguration, e.g.
#         T14 smoke 4's localhost -> ::1). Partial failures are the phenomenon under load (D-135): reported per run as
#         count and ratio, never invalidating.
#   B:    invalid if anything was invalidated at all (the mode isn't TTL-only).
function Get-InvalidationVerdict($Mode, $WorkerSent, $WorkerFailed, $ApiSent, $ApiFailed) {
    $reasons = @()
    $sides = [ordered]@{ worker = @([decimal] $WorkerSent, [decimal] $WorkerFailed); API = @([decimal] $ApiSent, [decimal] $ApiFailed) }
    if ($Mode -eq "B") {
        if (($WorkerSent + $WorkerFailed + $ApiSent + $ApiFailed) -gt 0) { $reasons += "invalidations ran in TTL-only mode (worker $WorkerSent/$WorkerFailed, API $ApiSent/$ApiFailed)" }
    }
    else {
        $where = $(if ($Mode -eq "A") { "" } else { " outside the outage" })
        foreach ($side in $sides.Keys) {
            $sent = $sides[$side][0]; $failed = $sides[$side][1]
            if ($sent -le 0) {
                if ($failed -gt 0) { $reasons += "every one of the ${side}'s $failed invalidations failed$where" }
                else { $reasons += "the $side sent no invalidations$where" }
            }
        }
    }
    $report = [ordered]@{
        worker = [ordered]@{ sent = [decimal] $WorkerSent; failed = [decimal] $WorkerFailed; failed_ratio = (Format-FailedRatio $WorkerSent $WorkerFailed) }
        api = [ordered]@{ sent = [decimal] $ApiSent; failed = [decimal] $ApiFailed; failed_ratio = (Format-FailedRatio $ApiSent $ApiFailed) }
    }
    return [ordered]@{ reasons = $reasons; report = $report }
}
