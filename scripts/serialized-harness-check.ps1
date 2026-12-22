<#
.SYNOPSIS
Shows the gate against a serialized harness working (D-188, D-133, D-183). Not run in CI.

.DESCRIPTION
Copies services\ledger-api (without target), with infra\postgres\init beside it as in the repository, to a fresh
temporary folder, applies one substitution to one test source file there (the old text must occur exactly once, or
the script stops), runs the listed tests with the Maven wrapper in the copy and reads their surefire XML reports. The
working tree is never written.

  baseline     unmutated: the control and the six proofs pass.
  serialized   ConcurrentRequestHarness.fire() sends one request at a time (send() inside a class-wide synchronized
               block). The control's round must fail on n > 1 ("harness produced no overlap"); BUG-013's regression
               test, which doesn't fire through fire(), and the six proofs, whose server overlap is report-only, must
               pass. Their overlap lines are printed.
  latch-1      D-133's barrier needs one request instead of two. BUG-013's regression test must fail on
               "two requests in the handler at once" (BUG-013's stage-first evidence).

Needs Docker (Testcontainers). Every Maven log is kept in -LogDir. Exit 0 when every check passed, 1 otherwise.

.PARAMETER LogDir
Where the Maven logs go (default: a new folder under the temp directory).

.EXAMPLE
.\scripts\serialized-harness-check.ps1
#>
param([string] $LogDir = "")
$ErrorActionPreference = "Stop"
$SmokeName = "serialized-harness-check"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$Api = Join-Path $Root "services\ledger-api"
$Pkg = "src\test\java\dev\aryanyeole\ledgerapi"
$Utf8 = New-Object System.Text.UTF8Encoding $false
if (-not $LogDir) { $LogDir = Join-Path ([IO.Path]::GetTempPath()) ("serialized-harness-check-" + (Get-Date -Format "yyyyMMdd-HHmmss")) }
New-Item -ItemType Directory -Force $LogDir | Out-Null

$Control = "CheckThenInsertIdempotencyTest"
$Naive = "naiveIdempotencyLetsDuplicatesThrough"
$Regression = "twoRequestsInTheHandlerAtOnceAlwaysDuplicate"
# Each proof: the surefire selector and the prefix of the line that prints its server overlap.
$Proofs = @(
    [pscustomobject]@{ Class = "ConcurrentIdempotentTransferTest"; Select = "ConcurrentIdempotentTransferTest"; Line = "CONCURRENCY real round=" },
    [pscustomobject]@{ Class = "OppositeTransfersNoDeadlockTest"; Select = "OppositeTransfersNoDeadlockTest"; Line = "DEADLOCK round=" },
    [pscustomobject]@{ Class = "ConcurrentIdempotentPaymentTest"; Select = "ConcurrentIdempotentPaymentTest"; Line = "CONCURRENCY payments round=" },
    [pscustomobject]@{ Class = "PaymentAuthorizeLockOrderTest"; Select = "PaymentAuthorizeLockOrderTest"; Line = "PAYLOCK round=" },
    # The three tests that fire a burst through window().
    [pscustomobject]@{ Class = "RedisOutageTest"; Select = "RedisOutageTest#stopped+paused+flushed"; Line = "REDIS_OUTAGE burst overlap=" },
    [pscustomobject]@{ Class = "IdempotencyFastPathTest"; Select = "IdempotencyFastPathTest#twoWavesOfIdenticalRequests"; Line = "CONCURRENCY fastpath wave=1" }
)

function Count-Occurrences([string] $text, [string] $needle) {
    $count = 0; $at = 0
    while (($at = $text.IndexOf($needle, $at, [StringComparison]::Ordinal)) -ge 0) { $count++; $at += $needle.Length }
    return $count
}

# A copy of services\ledger-api without target, with at most one substitution (Old -> New, LF-normalised text).
# It keeps the repository's layout (<base>\services\ledger-api next to <base>\infra\postgres\init), because the
# Testcontainers Postgres runs ../../infra/postgres/init/01-roles.sh. Returns the copied ledger-api folder.
function New-Copy([string] $file, [string] $old, [string] $new) {
    $base = Join-Path ([IO.Path]::GetTempPath()) ("harness-copy-" + [guid]::NewGuid().ToString("N").Substring(0, 8))
    $dir = Join-Path $base "services\ledger-api"
    New-Item -ItemType Directory $dir | Out-Null
    New-Item -ItemType Directory (Join-Path $base "infra\postgres") | Out-Null
    Copy-Item -Recurse (Join-Path $Root "infra\postgres\init") (Join-Path $base "infra\postgres\init")
    Get-ChildItem -Force $Api | Where-Object { $_.Name -ne "target" } | ForEach-Object { Copy-Item -Recurse -Force $_.FullName $dir }
    if ($file) {
        $path = Join-Path $dir $file
        $text = [IO.File]::ReadAllText($path).Replace("`r`n", "`n")
        $n = Count-Occurrences $text $old
        if ($n -ne 1) { Remove-Copy $dir; throw "${file}: the old text occurs $n times, not once" }
        [IO.File]::WriteAllText($path, $text.Replace($old, $new), $Utf8)
    }
    return $dir
}

# Removes a copy made by New-Copy (its base folder, two levels above the ledger-api folder).
function Remove-Copy([string] $dir) { Remove-Item -Recurse -Force (Split-Path -Parent (Split-Path -Parent $dir)) }

# Runs the selected tests in the copy; returns the console lines and every testcase from the surefire reports.
function Invoke-Tests([string] $dir, [string] $name, [string[]] $selectors) {
    Push-Location $dir
    try {
        $run = Invoke-Native "mvnw test ($name)" (Join-Path $dir "mvnw.cmd") @("-B", "-ntp", "test",
            "-Dtest=$($selectors -join ',')", "-Dsurefire.failIfNoSpecifiedTests=false") -AllowFailure
    }
    finally { Pop-Location }
    $log = Join-Path $LogDir "$name.log"
    [IO.File]::WriteAllLines($log, [string[]] $run.Output, $Utf8)
    Log "$name`: mvnw exit $($run.Code); log $log"
    $cases = @()
    foreach ($report in @(Get-ChildItem (Join-Path $dir "target\surefire-reports") -Filter "TEST-*.xml" -ErrorAction SilentlyContinue)) {
        [xml] $xml = [IO.File]::ReadAllText($report.FullName)
        foreach ($case in @($xml.testsuite.testcase)) {
            $failure = @($case.failure) + @($case.error) | Where-Object { $_ } | Select-Object -First 1
            $cases += [pscustomobject]@{
                Class = ($case.classname -split '\.')[-1]; Name = $case.name; Failed = [bool] $failure
                Message = $(if ($failure) { [string] $failure.message } else { "" })
            }
        }
    }
    return [pscustomobject]@{ Output = $run.Output; Cases = $cases }
}

function Get-Cases($result, [string] $class, [string] $method = "") {
    return @($result.Cases | Where-Object { $_.Class -eq $class -and (-not $method -or $_.Name -like "$method*") })
}

function Test-Passed($result, [string] $label, [string] $class, [string] $method = "") {
    $cases = @(Get-Cases $result $class $method)
    $failed = @($cases | Where-Object { $_.Failed })
    Check $label ($cases.Count -gt 0 -and $failed.Count -eq 0) ("{0} testcase(s), {1} failed{2}" -f $cases.Count, $failed.Count,
        $(if ($failed.Count) { ": " + ($failed[0].Message -replace '\s+', ' ') } else { "" }))
}

function Test-FailedWith($result, [string] $label, [string] $class, [string] $method, [string] $expect) {
    $cases = @(Get-Cases $result $class $method)
    $hit = @($cases | Where-Object { $_.Failed -and $_.Message.Contains($expect) })
    $detail = if ($hit.Count) { ($hit[0].Message -replace '\s+', ' ') } elseif ($cases.Count) { "no failure containing '$expect'" } else { "testcase not run" }
    Check $label ($hit.Count -gt 0) $detail
}

function Show-Overlap($result, [string] $label) {
    foreach ($p in $Proofs) {
        $lines = @($result.Output | Where-Object { $_.Contains($p.Line) } | ForEach-Object { $_.Substring($_.IndexOf($p.Line)) })
        Check "$label $($p.Class) printed its overlap" ($lines.Count -gt 0) $(if ($lines.Count) { ($lines -join " || ") } else { "no '$($p.Line)' line" })
    }
}

$all = @($Control) + @($Proofs | ForEach-Object { $_.Select })

# baseline
$dir = New-Copy "" "" ""
try {
    $r = Invoke-Tests $dir "baseline" $all
    Test-Passed $r "baseline: $Control" $Control
    foreach ($p in $Proofs) { Test-Passed $r "baseline: $($p.Class)" $p.Class }
}
finally { Remove-Copy $dir }

# serialized: one request at a time through fire()
$old = "`t`t`t`t`t`treturn send(httpRequest);`n"
$new = "`t`t`t`t`t`tsynchronized (ConcurrentRequestHarness.class) {`n`t`t`t`t`t`t`treturn send(httpRequest);`n`t`t`t`t`t`t}`n"
$dir = New-Copy "$Pkg\ConcurrentRequestHarness.java" $old $new
try {
    $r = Invoke-Tests $dir "serialized" $all
    Test-FailedWith $r "serialized: the control's round fails" $Control $Naive "harness produced no overlap"
    Test-Passed $r "serialized: BUG-013's regression test (not through fire()) passes" $Control $Regression
    foreach ($p in $Proofs) { Test-Passed $r "serialized: $($p.Class) passes" $p.Class }
    Show-Overlap $r "serialized:"
}
finally { Remove-Copy $dir }

# latch-1: D-133's barrier releases on the first request
$dir = New-Copy "$Pkg\negativecontrols\NaiveTransferController.java" "(k) -> new CountDownLatch(2));" "(k) -> new CountDownLatch(1));"
try {
    $r = Invoke-Tests $dir "latch-1" @("$Control#$Regression")
    Test-FailedWith $r "latch-1: BUG-013's regression test fails" $Control $Regression "two requests in the handler at once"
}
finally { Remove-Copy $dir }

exit (Write-Summary "; logs in $LogDir")
