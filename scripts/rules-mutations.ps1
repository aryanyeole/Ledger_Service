<#
.SYNOPSIS
Shows each alert's key guard, and the recording rules' key terms, red once (D-051, D-169, D-183). Not run in CI.

.DESCRIPTION
For each named mutation: copies infra/prometheus to a fresh temporary folder, applies one substitution to one rule
file there (the old text must occur exactly once, or the script stops), runs promtool test rules on the listed test
files through the pinned Prometheus image, and expects it to fail with output naming the expected test (or, for a
recording-rule test, the expected expression). The working tree is never written.
First runs the unmutated copy, which must pass every test file. Prints a table of mutations and results.
Exit 0 when the baseline passed and every mutation went red with the expected failure, 1 otherwise.

.PARAMETER Only
Run only mutations whose id or name contains this text (the baseline always runs).

.EXAMPLE
.\scripts\rules-mutations.ps1
.\scripts\rules-mutations.ps1 -Only M2
#>
param([string] $Only = "")
$ErrorActionPreference = "Stop"
$SmokeName = "rules-mutations"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Source = Join-Path $Root "infra\prometheus"
$PrometheusImage = "prom/prometheus:v3.13.7"
$AllTests = @("*_test.yml")
$A = "alerts_test.yml"
$S = "slo_alerts_test.yml"
$R = "slo_resets_test.yml"
$Utf8 = New-Object System.Text.UTF8Encoding $false

# Old and New are literal text; \n stands for a line break (the rule files use LF).
function M([string] $Id, [string] $Target, [string] $Change, [string] $File, [string] $Old, [string] $New, [string[]] $Tests, [string] $Expect) {
    [pscustomobject]@{ Id = $Id; Target = $Target; Change = $Change; File = $File; Old = $Old.Replace('\n', "`n");
        New = $New.Replace('\n', "`n"); Tests = $Tests; Expect = $Expect }
}
$Mutations = @(
    (M "M01" "SettlementWorkerDown" "for: 30s removed" "rules/alerts.yml" 'up{job="settlement-worker"} == 0\n        for: 30s' 'up{job="settlement-worker"} == 0' @($A) "one failed scrape doesn't fire"),
    (M "M02" "LedgerApiDown" "for: 30s removed" "rules/alerts.yml" 'up{job="ledger-api"} == 0\n        for: 30s' 'up{job="ledger-api"} == 0' @($A) "one failed scrape doesn't fire"),
    (M "M03" "KafkaExporterDown" "for: 30s removed" "rules/alerts.yml" 'up{job="kafka-exporter"} == 0\n        for: 30s' 'up{job="kafka-exporter"} == 0' @($A) "one failed scrape doesn't fire"),
    (M "M04" "HikariPendingConnections" "for: 30s removed" "rules/alerts.yml" 'hikaricp_connections_pending > 0\n        for: 30s' 'hikaricp_connections_pending > 0' @($A) "Hikari pending for 20 s doesn't fire"),
    (M "M05" "OutboxBacklogOld" "owned=""true"" matcher removed" "rules/alerts.yml" 'ledger_outbox_oldest_unpublished_age_seconds{owned="true"} > 60' 'ledger_outbox_oldest_unpublished_age_seconds > 60' @($A) "outbox backlog over 60 s fires, only for the owned topic"),
    (M "M06" "OutboxSamplerStale" "for: 15s removed" "rules/alerts.yml" 'ledger_outbox_backlog_sampled_seconds > 30\n        for: 15s' 'ledger_outbox_backlog_sampled_seconds > 30' @($A) "outbox sampler's startup 0 and a healthy sampler don't fire"),
    (M "M07" "OutboxUnownedTopicRows" "owned=""false"" matcher removed" "rules/alerts.yml" 'ledger_outbox_unpublished_rows{owned="false"} > 0' 'ledger_outbox_unpublished_rows > 0' @($A) "unpublished rows for an unowned topic fire"),
    (M "M08" "SettlementLagNotDraining" "not-below-window-max term removed" "rules/alerts.yml" '\n          and ledger:settlement_lag:sum >= max_over_time(ledger:settlement_lag:sum[2m])' '' @($A) "draining settlement backlog doesn't fire"),
    (M "M09" "SettlementLagNotDraining" "window min > 0 becomes >= 0" "rules/alerts.yml" 'min_over_time(ledger:settlement_lag:sum[2m]) > 0' 'min_over_time(ledger:settlement_lag:sum[2m]) >= 0' @($A) "raw lag -1 on a partition with nothing to read doesn't fire"),
    (M "M10" "ledger:settlement_lag:partition" "raw lag kept where -1 (>= 0 filter removed)" "rules/recording.yml" 'kafka_consumergroup_lag{consumergroup="settlement-worker"} >= 0)' 'kafka_consumergroup_lag{consumergroup="settlement-worker"})' @($A) "raw lag -1 with a growing uncommitted partition fires"),
    (M "M11" "DeadLetterProduced" "first-appearance term removed" "rules/alerts.yml" '\n          or (settlement_dead_letters_total unless settlement_dead_letters_total offset 5m)' '' @($A) "dead letter fires on first appearance"),
    (M "M12" "DeadlockDetected" "sqlstate=""40P01"" removed from the worker increase term" "rules/alerts.yml" 'or increase(settlement_retries_total{sqlstate="40P01"}[5m]) > 0' 'or increase(settlement_retries_total[5m]) > 0' @($A) "deadlock fires on the API counter and on a worker 40P01 retry"),
    (M "M13" "DeadlockDetected" "40P01 first-appearance term removed" "rules/alerts.yml" '\n          or (settlement_retries_total{sqlstate="40P01"} unless settlement_retries_total{sqlstate="40P01"} offset 5m)' '' @($A) "deadlock fires on the API counter and on a worker 40P01 retry"),
    (M "M14" "LedgerDrift" "freshness join removed" "rules/alerts.yml" 'ledger_escrow_drift_amount != 0)\n          and on (instance, job) (ledger:reconciliation_fresh:bool == 1)' 'ledger_escrow_drift_amount != 0)' @($A) "drift from a stale instance doesn't fire"),
    (M "M15" "ReconciliationStale" "newest run (min wait) becomes oldest (max wait)" "rules/alerts.yml" '          or min(\n            time() - (' '          or max(\n            time() - (' @($A) "reconciliation by the lease holder only doesn't fire"),
    (M "M16" "ReconciliationStale" "absent() term removed" "rules/alerts.yml" 'absent(ledger_reconciliation_interval_seconds)\n          or ' '' @($A) "reconciliation disabled everywhere fires"),
    (M "M17" "ledger:reconciliation_freshness_bound:seconds" "lease TTL ignored (bound = 2 x interval)" "rules/recording.yml" 'ledger_reconciliation_lease_ttl_seconds > ledger_reconciliation_interval_seconds\n          or ledger_reconciliation_interval_seconds)' 'ledger_reconciliation_interval_seconds)' @($A) "a lease TTL above the interval sets the staleness threshold"),
    (M "M18" "OldestAuthorizedPaymentAge" "freshness join removed" "rules/alerts.yml" 'ledger_oldest_authorized_payment_age_seconds > 300\n          and on (instance, job) (ledger:reconciliation_fresh:bool == 1)' 'ledger_oldest_authorized_payment_age_seconds > 300' @($A) "oldest AUTHORIZED payment over 300 s fires from a fresh run only"),
    (M "M19" "BalanceInvalidationFailingWorker" "ratio > 0.5 becomes any failure rate > 0" "rules/alerts.yml" '\n          / sum by (instance, job) (rate(settlement_balance_invalidations_total[5m])) > 0.5' ' > 0' @($A) "API invalidations mostly failing fire; the worker's 0.4 doesn't"),
    (M "M20" "BalanceInvalidationFailingApi" "ratio > 0.5 becomes any failure rate > 0" "rules/alerts.yml" '\n          / sum by (instance, job) (rate(ledger_balance_cache_invalidation_total[5m])) > 0.5' ' > 0' @($A) "worker invalidations mostly failing fire; the API's 0.4 doesn't"),
    (M "M21" "SLOFastBurn" "5 m window guard removed" "rules/alerts.yml" 'slo:burn_rate:rate1h > 8.4 and on (slo) slo:burn_rate:rate5m > 8.4' 'slo:burn_rate:rate1h > 8.4' @($S) "SLO-1 recovered for 10 m after 50 m"),
    (M "M22" "SLOFastBurn" "1 h window guard removed" "rules/alerts.yml" 'slo:burn_rate:rate1h > 8.4 and on (slo) slo:burn_rate:rate5m > 8.4' 'slo:burn_rate:rate5m > 8.4' @($S) "SLO-1 a 5 m spike after a clean hour"),
    (M "M23" "SLOFastBurn" "threshold 8.4 becomes 8.3" "rules/alerts.yml" 'slo:burn_rate:rate1h > 8.4 and on (slo) slo:burn_rate:rate5m > 8.4' 'slo:burn_rate:rate1h > 8.3 and on (slo) slo:burn_rate:rate5m > 8.3' @($S) "burn 8.39, just under the fast threshold"),
    (M "M24" "SLOSlowBurn" "30 m window guard removed" "rules/alerts.yml" 'slo:burn_rate:rate6h > 2.8 and on (slo) slo:burn_rate:rate30m > 2.8' 'slo:burn_rate:rate6h > 2.8' @($S) "SLO-1 recovered for 35 m after 6 h"),
    (M "M25" "SLOSlowBurn" "6 h window guard removed" "rules/alerts.yml" 'slo:burn_rate:rate6h > 2.8 and on (slo) slo:burn_rate:rate30m > 2.8' 'slo:burn_rate:rate30m > 2.8' @($S) "SLO-1 a 30 m burst after a clean 6 h"),
    (M "M26" "SLOSlowBurn" "threshold 2.8 becomes 2.7" "rules/alerts.yml" 'slo:burn_rate:rate6h > 2.8 and on (slo) slo:burn_rate:rate30m > 2.8' 'slo:burn_rate:rate6h > 2.7 and on (slo) slo:burn_rate:rate30m > 2.7' @($S) "burn 2.79, just under the slow threshold"),
    (M "M27" "slo:error_ratio:rate5m (SLO-1)" "409 counted as a valid request" "rules/slo.yml" 'status!~"400|401|404|409|422"}[5m]' 'status!~"400|401|404|422"}[5m]' @("slo_test.yml") 'slo:error_ratio:rate5m{slo=\"write_availability\"}", time: 7h'),
    (M "M28" "slo:error_ratio:rate5m (SLO-1)" "or vector(0) removed" "rules/slo.yml" 'status=~"5.."}[5m])) or vector(0))' 'status=~"5.."}[5m])))' @("slo_test.yml") 'slo:error_ratio:rate5m{slo=\"write_availability\"}", time: 1h'),
    (M "M29" "slo:error_ratio:rate5m (SLO-2)" "good bucket le=""0.25"" becomes le=""0.1""" "rules/slo.yml" 'status=~"2..", le="0.25"}[5m]' 'status=~"2..", le="0.1"}[5m]' @("slo_test.yml") 'slo:error_ratio:rate5m{slo=\"write_latency\"}'),
    (M "M30" "slo:error_ratio:rate5m (SLO-3)" "good bucket le=""30.0"" becomes le=""30""" "rules/slo.yml" 'seconds_bucket{le="30.0"}[5m]' 'seconds_bucket{le="30"}[5m]' @("slo_test.yml") 'slo:error_ratio:rate5m{slo=\"settlement_timeliness\"}'),
    (M "M31" "slo:burn_rate:rate5m" "divides by the objective, not 1 - objective" "rules/slo.yml" 'clamp_min(slo:error_ratio:rate5m / on (slo) (1 - slo:objective:ratio), 0)' 'clamp_min(slo:error_ratio:rate5m / on (slo) slo:objective:ratio, 0)' @("slo_test.yml") 'slo:burn_rate:rate5m{slo=\"write_availability\"}'),
    (M "M32" "slo:error_budget_remaining:ratio7d" "budget remaining = burn rate (1 - dropped)" "rules/slo.yml" 'clamp_max(1 - slo:burn_rate:rate7d, 1)' 'clamp_max(slo:burn_rate:rate7d, 1)' @("slo_7d_test.yml") 'slo:error_budget_remaining:ratio7d'),
    (M "M33" "ReconciliationStale" "a fresh worker's wait counted from 1970, not its process start" "rules/alerts.yml" '\n              or on (instance, job) process_start_time_seconds' '' @($A) "a restarted worker before its first run doesn't fire"),
    (M "M34" "BalanceInvalidationFailingWorker" "20-invalidation minimum removed" "rules/alerts.yml" '\n          and sum by (instance, job) (increase(settlement_balance_invalidations_total[5m])) >= 20' '' @($A) "7 of 7 invalidations failing doesn't fire"),
    (M "M35" "BalanceInvalidationFailingApi" "20-invalidation minimum removed" "rules/alerts.yml" '\n          and sum by (instance, job) (increase(ledger_balance_cache_invalidation_total[5m])) >= 20' '' @($A) "7 of 7 invalidations failing doesn't fire"),
    (M "M36" "slo:error_ratio:rate5m (write_latency)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'status=~"2.."}[5m])),\n            0, 1' 'status=~"2.."}[5m])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate5m", slo="write_latency"} -'),
    (M "M37" "slo:error_ratio:rate30m (write_latency)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'status=~"2.."}[30m])),\n            0, 1' 'status=~"2.."}[30m])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate30m", slo="write_latency"} -'),
    (M "M38" "slo:error_ratio:rate1h (write_latency)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'status=~"2.."}[1h])),\n            0, 1' 'status=~"2.."}[1h])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate1h", slo="write_latency"} -'),
    (M "M39" "slo:error_ratio:rate6h (write_latency)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'status=~"2.."}[6h])),\n            0, 1' 'status=~"2.."}[6h])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate6h", slo="write_latency"} -'),
    (M "M40" "slo:error_ratio:rate7d (write_latency)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'status=~"2.."}[7d])),\n            0, 1' 'status=~"2.."}[7d])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate7d", slo="write_latency"} -'),
    (M "M41" "slo:error_ratio:rate5m (settlement_timeliness)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'sum(rate(settlement_authorize_to_terminal_seconds_count[5m])),\n            0, 1' 'sum(rate(settlement_authorize_to_terminal_seconds_count[5m])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate5m", slo="settlement_timeliness"} -'),
    (M "M42" "slo:error_ratio:rate30m (settlement_timeliness)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'sum(rate(settlement_authorize_to_terminal_seconds_count[30m])),\n            0, 1' 'sum(rate(settlement_authorize_to_terminal_seconds_count[30m])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate30m", slo="settlement_timeliness"} -'),
    (M "M43" "slo:error_ratio:rate1h (settlement_timeliness)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'sum(rate(settlement_authorize_to_terminal_seconds_count[1h])),\n            0, 1' 'sum(rate(settlement_authorize_to_terminal_seconds_count[1h])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate1h", slo="settlement_timeliness"} -'),
    (M "M44" "slo:error_ratio:rate6h (settlement_timeliness)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'sum(rate(settlement_authorize_to_terminal_seconds_count[6h])),\n            0, 1' 'sum(rate(settlement_authorize_to_terminal_seconds_count[6h])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate6h", slo="settlement_timeliness"} -'),
    (M "M45" "slo:error_ratio:rate7d (settlement_timeliness)" "lower clamp removed (0 becomes -Inf)" "rules/slo.yml" 'sum(rate(settlement_authorize_to_terminal_seconds_count[7d])),\n            0, 1' 'sum(rate(settlement_authorize_to_terminal_seconds_count[7d])),\n            -Inf, 1' @($R) 'slo:error_ratio:rate7d", slo="settlement_timeliness"} -')
)

function Count-Occurrences([string] $text, [string] $needle) {
    $count = 0; $at = 0
    while (($at = $text.IndexOf($needle, $at, [StringComparison]::Ordinal)) -ge 0) { $count++; $at += $needle.Length }
    return $count
}
function New-Copy {
    $dir = Join-Path ([IO.Path]::GetTempPath()) ("rules-mutation-" + [Guid]::NewGuid().ToString("N").Substring(0, 12))
    New-Item -ItemType Directory -Path $dir | Out-Null
    Copy-Item -Path (Join-Path $Source "*") -Destination $dir -Recurse
    return $dir
}
function Invoke-Promtool([string] $dir, [string[]] $tests) {
    $cmd = "cd /etc/prometheus/tests && promtool test rules " + ($tests -join " ")
    return Invoke-Native "promtool" "docker" @("run", "--rm", "-v", "${dir}:/etc/prometheus:ro", "--entrypoint", "sh", $PrometheusImage, "-c", $cmd) -AllowFailure
}

$started = Get-Date
$base = New-Copy
try {
    $run = Invoke-Promtool $base $AllTests
    $passed = ($run.Code -eq 0) -and (@($run.Output | Where-Object { $_ -match "FAILED" }).Count -eq 0)
    Check "baseline (unmutated copy)" $passed ("promtool test rules {0}: exit {1}" -f ($AllTests -join " "), $run.Code)
    if (-not $passed) { $run.Output | Select-Object -First 40 | ForEach-Object { Log "  $_" } }
}
finally { Remove-Item -Recurse -Force $base }

$rows = New-Object System.Collections.Generic.List[object]
foreach ($m in $Mutations) {
    if ($Only -and -not ($m.Id -like "*$Only*" -or $m.Target -like "*$Only*")) { continue }
    $dir = New-Copy
    try {
        $path = Join-Path $dir ($m.File -replace "/", "\")
        # A Windows checkout may have CRLF; the substitutions are written with LF.
        $text = [IO.File]::ReadAllText($path).Replace("`r`n", "`n")
        $n = Count-Occurrences $text $m.Old
        if ($n -ne 1) { throw "$($m.Id): old text occurs $n times in $($m.File), expected exactly once" }
        [IO.File]::WriteAllText($path, $text.Replace($m.Old, $m.New), $Utf8)
        $run = Invoke-Promtool $dir $m.Tests
        $all = $run.Output -join "`n"
        $named = $all.Contains($m.Expect)
        $red = ($run.Code -ne 0) -and $named
        $rows.Add([pscustomobject]@{ Id = $m.Id; Target = $m.Target; Mutation = $m.Change; "Expected failure" = $m.Expect;
            Result = $(if ($red) { "RED" } elseif ($run.Code -ne 0) { "RED, other failure" } else { "NOT RED" }) })
        Check ("{0} {1}: {2}" -f $m.Id, $m.Target, $m.Change) $red ("exit {0}; expected failure named: {1}" -f $run.Code, $named)
        if (-not $red) { $run.Output | Select-Object -First 30 | ForEach-Object { Log "  $_" } }
    }
    finally { Remove-Item -Recurse -Force $dir }
}

Write-Host ""
Write-Host "| Id | Alert or rule | Mutation | Expected failing test or expression | Result |"
Write-Host "|---|---|---|---|---|"
foreach ($r in $rows) {
    Write-Host ("| {0} | {1} | {2} | {3} | {4} |" -f $r.Id, $r.Target, $r.Mutation, $r."Expected failure".Replace('\"', '"'), $r.Result)
}
$code = Write-Summary ("; {0:N0} s" -f ((Get-Date) - $started).TotalSeconds)
exit $code
