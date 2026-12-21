<#
.SYNOPSIS
Builds the Compose images for ledger-api and settlement-worker (D-167).

.DESCRIPTION
1. GIT_SHA: git rev-parse --short=12 HEAD when the working tree is clean (git status --porcelain prints nothing).
   With a dirty tree the images are built without it, so both services log version "unknown" plus version_unknown
   (D-156, D-159) instead of a sha that doesn't describe the build; a WARNING says so.
2. Packages the ledger-api jar (.\mvnw.cmd -q -DskipTests package), so the jar in the image matches the sha.
3. docker compose build ledger-api settlement-worker, with --build-arg GIT_SHA=<sha> on a clean tree.
Prints the sha it used ("" for none) as its last line, for scripts\compose-smoke.ps1.

.EXAMPLE
.\scripts\compose-build.ps1
#>
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot

function Log([string] $message) { Write-Host ("[compose-build] " + $message) }

# Runs a native command without letting its stderr become a terminating error (Windows PowerShell 5.1 turns a
# 2>&1-captured stderr line into an ErrorRecord). Streams the output; throws, naming the step, on a non-zero exit.
function Invoke-Native([string] $Step, [string] $Exe, [string[]] $Arguments) {
    $previous = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Exe @Arguments 2>&1 | ForEach-Object { Write-Host "  $_" }
        $code = $LASTEXITCODE
    }
    finally { $ErrorActionPreference = $previous }
    if ($code -ne 0) { throw "$Step failed (exit $code)" }
}

Push-Location $Root
try {
    $dirty = @(git status --porcelain)
    if ($LASTEXITCODE -ne 0) { throw "git status failed (exit $LASTEXITCODE)" }
    if ($dirty.Count -eq 0) {
        $sha = (git rev-parse --short=12 HEAD).Trim()
        if ($LASTEXITCODE -ne 0) { throw "git rev-parse failed (exit $LASTEXITCODE)" }
        Log "working tree clean: GIT_SHA=$sha"
    }
    else {
        $sha = ""
        Write-Warning ("[compose-build] the working tree has $($dirty.Count) uncommitted change(s): building without GIT_SHA, " +
            "so both services log version `"unknown`" and version_unknown. Commit or stash them for a sha-labelled build.")
    }

    Log "packaging the ledger-api jar"
    Push-Location (Join-Path $Root "services\ledger-api")
    try { Invoke-Native "package the jar" ".\mvnw.cmd" @("-q", "-DskipTests", "package") } finally { Pop-Location }

    $buildArgs = @("compose", "build")
    if ($sha) { $buildArgs += @("--build-arg", "GIT_SHA=$sha") }
    $buildArgs += @("ledger-api", "settlement-worker")
    Log ("docker " + ($buildArgs -join " "))
    Invoke-Native "docker compose build" "docker" $buildArgs
    Log "built"
}
finally { Pop-Location }

Write-Output $sha
