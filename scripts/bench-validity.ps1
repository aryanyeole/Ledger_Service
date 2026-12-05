# The cache benchmark's invalidation validity rule (D-146, BUG-017), dot-sourced by bench-cache.ps1 and its test.

function Format-FailedRatio($sent, $failed) {
    $attempts = [decimal] $sent + [decimal] $failed
    if ($attempts -eq 0) { return $null }
    return ([Math]::Round(([decimal] $failed / $attempts), 4, [MidpointRounding]::ToEven)).ToString("0.0000", [Globalization.CultureInfo]::InvariantCulture)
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
