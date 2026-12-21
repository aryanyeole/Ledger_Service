<#
.SYNOPSIS
kafka-exporter compatibility check against Compose's Kafka (D-166). Local only, not run in CI.

.DESCRIPTION
Runs the kafka-exporter image with the flags of Compose's kafka-exporter service (read from docker compose config),
only the group and topic filters changed to this run's scratch names, as a throwaway container on the Compose network
against kafka:29092, plus a throwaway Prometheus (the pinned image, scraping it every second) to evaluate the derived
lag expression (D-166; scripts\compose-common.ps1). Both publish on random 127.0.0.1 ports (D-029).
scripts\exporter_smoke_client.py runs in the settlement-worker image (aiokafka 0.14.0, kafka:29092):
  setup: a scratch topic with 3 partitions, 10 records each (N = 30), then the records before offset 2 deleted, so
         every partition's oldest offset is 2 and end - oldest = 8.
  main group: a subscribed member commits 3, 5 and 7 (k = 15) and stays a member.
  group a: commits 3 and 5, nothing on partition 2, and leaves.
  group b: joins, commits nothing, and leaves.
Checks:
  main, member present: kafka_consumergroup_lag sums to N - k; kafka_consumergroup_current_offset equals the broker's
    commits (kafka-consumer-groups.sh --describe); the topic's end and oldest offsets are 10 and 2; members = 1; the
    derived lag equals the raw lag.
  case a: raw lag and current_offset are -1 on partition 2; the derived value there is end - oldest (8).
  case b: no group lag or current_offset series for the topic; the derived expression gives end - oldest (8) on
    every partition.
  main, after the member leaves (LeaveGroup; the broker reports the group Empty): members = 0, and the same lag and
    offset series are still reported.
Always: removes the containers, deletes the scratch groups and topic, and checks they're gone.
Needs Compose's Kafka (started here) and the settlement-worker image (scripts\compose-build.ps1).
-KafkaVersion overrides --kafka.version, for evidence runs with another value; the default keeps Compose's.
Exit 0 when every check passed, 1 otherwise.

.EXAMPLE
.\scripts\exporter-smoke.ps1
.\scripts\exporter-smoke.ps1 -KafkaVersion 2.0.0
#>
param(
    [string] $KafkaVersion = "",
    [int] $TimeoutSeconds = 60
)
$ErrorActionPreference = "Stop"
$SmokeName = "exporter-smoke"
. (Join-Path $PSScriptRoot "compose-common.ps1")
$Root = Split-Path -Parent $PSScriptRoot
$ExporterImage = "danielqsj/kafka-exporter:v1.9.0"
$ClientImage = "ledger-service-settlement-worker"
$Partitions = 3
$PerPartition = 10
$DeleteBefore = 2
$MainCommits = @(3, 5, 7)
$N = $PerPartition * $Partitions
$K = ($MainCommits | Measure-Object -Sum).Sum
[Console]::OutputEncoding = [Text.Encoding]::UTF8

$runId = [guid]::NewGuid().ToString("N").Substring(0, 8)
$topic = "exporter-smoke-$runId"
$groupMain = "exporter-smoke-$runId"
$groupA = "exporter-smoke-$runId-a"
$groupB = "exporter-smoke-$runId-b"
$exporterName = "exporter-smoke-exporter-$runId"
$prometheusName = "exporter-smoke-prometheus-$runId"
$holdName = "exporter-smoke-client-$runId"
$tempDir = Join-Path ([IO.Path]::GetTempPath()) "exporter-smoke-$runId"

function KafkaTool([string] $Step, [string] $tool, [string[]] $toolArgs, [switch] $AllowFailure) {
    return Compose $Step (@("exec", "-T", "kafka", "/opt/kafka/bin/$tool", "--bootstrap-server", "localhost:29092") + $toolArgs) -AllowFailure:$AllowFailure
}

function Repeat-Map([long] $value) { $m = @{}; for ($p = 0; $p -lt $Partitions; $p++) { $m["$p"] = $value }; return $m }

# The exporter's samples for one metric name, as objects with Labels (hashtable) and Value (string).
function Get-Samples([string] $name) {
    $text = (Invoke-WebRequest -UseBasicParsing -TimeoutSec 15 "http://127.0.0.1:$script:exporterPort/metrics").Content
    $samples = @()
    foreach ($line in ($text -split "`n")) {
        if ($line -match ('^' + [regex]::Escape($name) + '\{([^}]*)\}\s+(\S+)')) {
            $labels = @{}
            foreach ($m in [regex]::Matches($Matches[1], '(\w+)="([^"]*)"')) { $labels[$m.Groups[1].Value] = $m.Groups[2].Value }
            $samples += [pscustomobject]@{ Labels = $labels; Value = $Matches[2] }
        }
    }
    return $samples
}

function To-Map($samples) { $m = @{}; foreach ($x in $samples) { $m[$x.Labels.partition] = [long][double]$x.Value }; return $m }

# What the exporter itself reports for one group on the scratch topic.
function Get-ExporterView([string] $group) {
    $lag = @(Get-Samples "kafka_consumergroup_lag" | Where-Object { $_.Labels.consumergroup -eq $group -and $_.Labels.topic -eq $topic })
    $current = @(Get-Samples "kafka_consumergroup_current_offset" | Where-Object { $_.Labels.consumergroup -eq $group -and $_.Labels.topic -eq $topic })
    $members = @(Get-Samples "kafka_consumergroup_members" | Where-Object { $_.Labels.consumergroup -eq $group })
    return [pscustomobject]@{
        Lag = (To-Map $lag); Current = (To-Map $current)
        End = (To-Map @(Get-Samples "kafka_topic_partition_current_offset" | Where-Object { $_.Labels.topic -eq $topic }))
        Oldest = (To-Map @(Get-Samples "kafka_topic_partition_oldest_offset" | Where-Object { $_.Labels.topic -eq $topic }))
        LagSum = [long](($lag | ForEach-Object { [double]$_.Value } | Measure-Object -Sum).Sum)
        Members = $(if ($members.Count -gt 0) { [int][double]$members[0].Value } else { $null })
    }
}

# Polls the exporter until $ok accepts its view of $group (or the timeout passes); returns the last view either way.
function Wait-View([string] $group, [scriptblock] $ok) {
    $script:lastView = $null
    try {
        Wait-Until "the exporter's view of $group" $TimeoutSeconds {
            try { $script:lastView = Get-ExporterView $group } catch { return $false }
            & $ok $script:lastView
        } | Out-Null
    }
    catch { }
    if ($null -eq $script:lastView) { return [pscustomobject]@{ Lag = @{}; Current = @{}; End = @{}; Oldest = @{}; LagSum = 0; Members = $null } }
    return $script:lastView
}

# Polls the throwaway Prometheus until the derived lag for $group equals $expected (or the timeout passes).
function Wait-Derived([string] $group, $expected) {
    $expr = Get-DerivedLagExpr $group $topic
    $script:lastDerived = @{}
    try {
        Wait-Until "the derived lag of $group" $TimeoutSeconds {
            try { $script:lastDerived = Get-PartitionValues $script:prometheusBase $expr } catch { return $false }
            Same-Map $script:lastDerived $expected
        } | Out-Null
    }
    catch { }
    return $script:lastDerived
}

function Get-BrokerCommitted([string] $group) {
    $out = (KafkaTool "describe $group" "kafka-consumer-groups.sh" @("--describe", "--group", $group) -AllowFailure).Output
    $map = @{}; $header = $null
    foreach ($line in $out) {
        $cells = @($line.Trim() -split "\s+")
        if ($cells[0] -eq "GROUP") { $header = $cells; continue }
        if ($null -eq $header -or $cells.Count -lt 4 -or $cells[0] -ne $group) { continue }
        $row = @{}; for ($i = 0; $i -lt [Math]::Min($header.Count, $cells.Count); $i++) { $row[$header[$i]] = $cells[$i] }
        if ($row["TOPIC"] -eq $topic -and $row["CURRENT-OFFSET"] -match '^\d+$') { $map[$row["PARTITION"]] = [long]$row["CURRENT-OFFSET"] }
    }
    return $map
}

# STATE and #MEMBERS are the last two cells: an Empty group's ASSIGNMENT-STRATEGY cell is blank, which shifts the rest.
function Get-BrokerState([string] $group) {
    $lines = (KafkaTool "describe $group's state" "kafka-consumer-groups.sh" @("--describe", "--group", $group, "--state")).Output
    $row = @($lines | Where-Object { $_.Trim() -like "$group *" }) | Select-Object -First 1
    if (-not $row) { return $null }
    $cells = @($row.Trim() -split "\s+")
    return [pscustomobject]@{ State = $cells[-2]; Members = [int]$cells[-1] }
}

function Parse-Events([string[]] $lines) {
    $events = @()
    foreach ($line in $lines) { try { $events += ($line | ConvertFrom-Json) } catch { } }
    return $events
}

function Client-Args([string[]] $commandArgs) {
    $scripts = (Resolve-Path $PSScriptRoot).Path
    return @("--network", $script:network, "-v", "${scripts}:/smoke:ro", "--entrypoint", "python", $ClientImage, "-I",
        "/smoke/exporter_smoke_client.py", "--bootstrap", "kafka:29092", "--timeout", "$TimeoutSeconds") + $commandArgs
}

# Runs the client to completion; returns its events, throwing on an error event or a non-zero exit.
function Run-Client([string] $what, [string[]] $commandArgs) {
    $r = Invoke-Native $what "docker" (@("run", "--rm") + (Client-Args $commandArgs)) -AllowFailure
    $events = Parse-Events $r.Output
    $err = @($events | Where-Object { $_.event -eq "error" }) | Select-Object -First 1
    if ($err) { throw "$what`: $($err.exception_class): $($err.message)" }
    if ($r.Code -ne 0) { throw "$what failed (exit $($r.Code)): $(($r.Output | Select-Object -Last 3) -join ' | ')" }
    return $events
}

function Format-Committed($event) { return (($event.committed.PSObject.Properties | ForEach-Object { "p$($_.Name)=$(if ($null -eq $_.Value) { 'none' } else { $_.Value })" }) -join " ") }

Push-Location $Root
$step = "start"
$started = @()
$versionFlag = ""
try {
    $step = "preflight"
    Compose "start kafka" @("up", "-d", "--wait", "kafka") | Out-Null
    $kafkaId = ContainerId "kafka"
    $script:network = ((Invoke-Native "find the Compose network" "docker" @("inspect", "--format", "{{range `$k, `$v := .NetworkSettings.Networks}}{{`$k}} {{end}}", $kafkaId)).Output -join " ").Trim().Split(" ")[0]
    $kafkaImage = ((Invoke-Native "kafka image" "docker" @("inspect", "--format", "{{.Config.Image}}", $kafkaId)).Output | Select-Object -First 1).Trim()
    Invoke-Native "find the settlement-worker image (run scripts\compose-build.ps1 first)" "docker" @("image", "inspect", "--format", "{{.Id}}", $ClientImage) | Out-Null
    $config = ((Compose "read the Compose config" @("config", "--format", "json")).Output -join "`n") | ConvertFrom-Json
    $prometheusImage = $config.services.prometheus.image
    $flags = @($config.services.'kafka-exporter'.command | ForEach-Object { $_.Replace('$$', '$') } | ForEach-Object {
        if ($_ -like "--group.filter=*") { "--group.filter=^" + [regex]::Escape($groupMain) + '(-a|-b)?$' }
        elseif ($_ -like "--topic.filter=*") { "--topic.filter=^" + [regex]::Escape($topic) + '$' }
        elseif ($KafkaVersion -and $_ -like "--kafka.version=*") { "--kafka.version=$KafkaVersion" }
        else { $_ }
    })
    $versionFlag = ($flags | Where-Object { $_ -like "--kafka.version=*" }) -join ""
    Log "broker image $kafkaImage on network $script:network"
    Log "exporter $ExporterImage $($flags -join ' ')"
    Log "prometheus $prometheusImage (throwaway, 1 s scrapes) for the derived lag"

    $step = "setup"
    $events = Run-Client "client setup" @("setup", "--topic", $topic, "--partitions", "$Partitions", "--per-partition", "$PerPartition", "--delete-before", "$DeleteBefore")
    $deleted = @($events | Where-Object { $_.event -eq "records_deleted" }) | Select-Object -First 1
    $low = @{}; if ($deleted) { foreach ($pr in $deleted.low_watermarks.PSObject.Properties) { $low[$pr.Name] = [long]$pr.Value } }
    Check "setup: $N records, oldest offset $DeleteBefore on every partition" (Same-Map $low (Repeat-Map $DeleteBefore)) ("delete_records low watermarks {0}" -f (Format-Map $low))

    $step = "groups"
    Invoke-Native "start the main group's member" "docker" (@("run", "-d", "--name", $holdName) + (Client-Args @("group", "--topic", $topic, "--group", $groupMain, ("--commit=" + ($MainCommits -join ",")), "--hold"))) | Out-Null
    $started += $holdName
    $mainEvent = Wait-Until "the main group's committed event" ($TimeoutSeconds + 30) {
        $ev = Parse-Events (Invoke-Native "client output" "docker" @("logs", $holdName) -AllowFailure).Output
        $err = @($ev | Where-Object { $_.event -eq "error" }) | Select-Object -First 1
        if ($err) { throw "main group client: $($err.exception_class): $($err.message)" }
        @($ev | Where-Object { $_.event -eq "committed" }) | Select-Object -First 1
    }
    $aEvent = @(Run-Client "client group a" @("group", "--topic", $topic, "--group", $groupA, "--commit=3,5,-") | Where-Object { $_.event -eq "committed" })[0]
    $bEvent = @(Run-Client "client group b" @("group", "--topic", $topic, "--group", $groupB, "--commit=-,-,-") | Where-Object { $_.event -eq "committed" })[0]
    $brokerMain = Get-BrokerCommitted $groupMain
    $brokerA = Get-BrokerCommitted $groupA
    $brokerB = Get-BrokerCommitted $groupB
    $expectedMain = @{}; for ($p = 0; $p -lt $Partitions; $p++) { $expectedMain["$p"] = [long]$MainCommits[$p] }
    Check "broker: main group's commits" (Same-Map $brokerMain $expectedMain) ("kafka-consumer-groups.sh {0}; client {1}" -f (Format-Map $brokerMain), (Format-Committed $mainEvent))
    Check "broker: group a has no commit on p2" (Same-Map $brokerA @{ "0" = [long]3; "1" = [long]5 }) ("kafka-consumer-groups.sh {0}; client {1}" -f (Format-Map $brokerA), (Format-Committed $aEvent))
    Check "broker: group b has no commit" ($brokerB.Count -eq 0) ("kafka-consumer-groups.sh {0} committed partitions; client {1}" -f $brokerB.Count, (Format-Committed $bEvent))

    $step = "start the exporter and Prometheus"
    Invoke-Native "start the exporter" "docker" (@("run", "-d", "--name", $exporterName, "--network", $script:network, "-p", "127.0.0.1::9308", $ExporterImage) + $flags) | Out-Null
    $started += $exporterName
    $script:exporterPort = ((Invoke-Native "exporter port" "docker" @("port", $exporterName, "9308")).Output | Select-Object -First 1).Trim().Split(":")[-1]
    New-Item -ItemType Directory -Force $tempDir | Out-Null
    @(
        "global: {scrape_interval: 1s, scrape_timeout: 1s, evaluation_interval: 1s}",
        "scrape_configs:",
        "  - job_name: kafka-exporter",
        "    static_configs: [{targets: ['${exporterName}:9308']}]"
    ) | Set-Content -Encoding ascii (Join-Path $tempDir "prometheus.yml")
    Invoke-Native "start Prometheus" "docker" @("run", "-d", "--name", $prometheusName, "--network", $script:network, "-p", "127.0.0.1::9090",
        "-v", ($tempDir + ":/etc/prometheus:ro"), $prometheusImage) | Out-Null
    $started += $prometheusName
    $promPort = ((Invoke-Native "prometheus port" "docker" @("port", $prometheusName, "9090")).Output | Select-Object -First 1).Trim().Split(":")[-1]
    $script:prometheusBase = "http://127.0.0.1:$promPort"

    $step = "main group, member present"
    $view = Wait-View $groupMain { param($v) $v.Lag.Count -eq $Partitions -and $v.LagSum -eq ($N - $K) -and $v.Members -eq 1 }
    Check "main: lag sums to N - k (member present)" ($view.Lag.Count -eq $Partitions -and $view.LagSum -eq ($N - $K)) ("sum={0} expected {1} (N={2}, k={3}); per partition {4}" -f $view.LagSum, ($N - $K), $N, $K, (Format-Map $view.Lag))
    Check "main: current_offset equals the broker's commits" (Same-Map $view.Current $brokerMain) ("exporter {0}; broker {1}" -f (Format-Map $view.Current), (Format-Map $brokerMain))
    Check "topic end offsets = $PerPartition, oldest = $DeleteBefore" ((Same-Map $view.End (Repeat-Map $PerPartition)) -and (Same-Map $view.Oldest (Repeat-Map $DeleteBefore))) ("end {0}; oldest {1}" -f (Format-Map $view.End), (Format-Map $view.Oldest))
    Check "main: members = 1" ($view.Members -eq 1) "kafka_consumergroup_members=$($view.Members)"
    $derived = Wait-Derived $groupMain $view.Lag
    Check "main: derived lag equals the raw lag" ($view.Lag.Count -eq $Partitions -and (Same-Map $derived $view.Lag)) ("derived {0}; raw {1}" -f (Format-Map $derived), (Format-Map $view.Lag))

    $step = "case a"
    $viewA = Wait-View $groupA { param($v) $v.Lag.Count -eq $Partitions }
    Check "case a: raw lag -1 on the uncommitted partition" (Same-Map $viewA.Lag @{ "0" = [long]7; "1" = [long]5; "2" = [long]-1 }) ("raw lag {0}" -f (Format-Map $viewA.Lag))
    Check "case a: current_offset -1 on the uncommitted partition" (Same-Map $viewA.Current @{ "0" = [long]3; "1" = [long]5; "2" = [long]-1 }) ("current_offset {0}" -f (Format-Map $viewA.Current))
    $expectedA = @{ "0" = [long]7; "1" = [long]5; "2" = [long]($PerPartition - $DeleteBefore) }
    $derivedA = Wait-Derived $groupA $expectedA
    Check "case a: derived = raw lag, and end - oldest on p2" (Same-Map $derivedA $expectedA) ("derived {0}; expected {1}" -f (Format-Map $derivedA), (Format-Map $expectedA))

    $step = "case b"
    $viewB = Get-ExporterView $groupB
    Check "case b: no group lag or current_offset series for the topic" ($viewB.Lag.Count -eq 0 -and $viewB.Current.Count -eq 0) ("lag series {0}, current_offset series {1}, members {2}" -f $viewB.Lag.Count, $viewB.Current.Count, $(if ($null -eq $viewB.Members) { "no series" } else { $viewB.Members }))
    $expectedB = Repeat-Map ($PerPartition - $DeleteBefore)
    $derivedB = Wait-Derived $groupB $expectedB
    Check "case b: derived = end - oldest on every partition" (Same-Map $derivedB $expectedB) ("derived {0}; expected {1}" -f (Format-Map $derivedB), (Format-Map $expectedB))

    $step = "main group, no members"
    Invoke-Native "stop the main group's member" "docker" @("stop", "--time", "20", $holdName) | Out-Null
    $holdEvents = Parse-Events (Invoke-Native "client output" "docker" @("logs", $holdName) -AllowFailure).Output
    $left = @($holdEvents | Where-Object { $_.event -eq "left" }).Count -gt 0
    $exit = ((Invoke-Native "client exit code" "docker" @("inspect", "--format", "{{.State.ExitCode}}", $holdName)).Output | Select-Object -First 1).Trim()
    Check "main: client left the group" ($left -and $exit -eq "0") "left event: $left, exit code $exit"
    $state = Wait-Until "the broker to report the main group empty" $TimeoutSeconds { $s = Get-BrokerState $groupMain; if ($s -and $s.Members -eq 0) { $s } }
    Check "main: broker reports no members" ($state.Members -eq 0) ("state={0} members={1}" -f $state.State, $state.Members)
    $view = Wait-View $groupMain { param($v) $v.Members -eq 0 }
    Check "main: members = 0 after the client left" ($view.Members -eq 0) "kafka_consumergroup_members=$($view.Members)"
    Check "main: lag still reported with no members" ($view.Lag.Count -eq $Partitions -and $view.LagSum -eq ($N - $K)) ("sum={0} expected {1}; per partition {2}" -f $view.LagSum, ($N - $K), (Format-Map $view.Lag))
    Check "main: current_offset still equals the broker's commits" (Same-Map $view.Current $brokerMain) ("exporter {0}; broker {1}" -f (Format-Map $view.Current), (Format-Map $brokerMain))
}
catch {
    Check "smoke ($step)" $false $_.Exception.Message
}
finally {
    if ($started -contains $exporterName) {
        $logs = (Invoke-Native "exporter logs" "docker" @("logs", $exporterName) -AllowFailure).Output
        $errors = @($logs | Where-Object { $_ -match '^E\d{4} ' })
        Log ("exporter log lines: {0}, errors: {1}" -f $logs.Count, $errors.Count)
        $errors | Select-Object -First 5 | ForEach-Object { Log "  exporter error: $_" }
    }
    # -v: Prometheus' image declares VOLUME /prometheus; without it the throwaway leaves an anonymous volume behind.
    foreach ($name in @($prometheusName, $exporterName, $holdName)) { Invoke-Native "remove $name" "docker" @("rm", "-f", "-v", $name) -AllowFailure | Out-Null }
    if (Test-Path $tempDir) { Remove-Item -Recurse -Force $tempDir }
    try {
        foreach ($g in @($groupMain, $groupA, $groupB)) {
            $deleted = $false
            for ($i = 0; $i -lt 30 -and -not $deleted; $i++) {
                $r = KafkaTool "delete $g" "kafka-consumer-groups.sh" @("--delete", "--group", $g) -AllowFailure
                $text = $r.Output -join " "
                $deleted = ($text -match "does not exist") -or ($r.Code -eq 0 -and $text -notmatch "Error")
                if (-not $deleted) { Start-Sleep -Seconds 1 }
            }
        }
        KafkaTool "delete the scratch topic" "kafka-topics.sh" @("--delete", "--if-exists", "--topic", $topic) | Out-Null
        $groups = (KafkaTool "list groups" "kafka-consumer-groups.sh" @("--list")).Output | ForEach-Object { $_.Trim() }
        $leftover = @($groups | Where-Object { $_ -like "exporter-smoke-$runId*" })
        $topicGone = $false
        try { $topicGone = [bool](Wait-Until "the scratch topic to disappear" 30 { -not ((KafkaTool "list topics" "kafka-topics.sh" @("--list")).Output -contains $topic) }) } catch { }
        Check "scratch groups and topic deleted" ($leftover.Count -eq 0 -and $topicGone) ("groups left: {0}; topic listed: {1}" -f $(if ($leftover) { $leftover -join "," } else { "none" }), (-not $topicGone))
    }
    catch { Check "scratch groups and topic deleted" $false $_.Exception.Message }
    Pop-Location
}

exit (Write-Summary ("; {0}; topic {1}, groups {2}, {3}, {4}" -f $(if ($versionFlag) { $versionFlag } else { "kafka.version unknown" }), $topic, $groupMain, $groupA, $groupB))
