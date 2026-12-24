<#
.SYNOPSIS
  Generates the provenance dataset: runs the load generator, waits for the Flink job and cancels it.

.DESCRIPTION
  Before the main dataset, start the stack, run deploy/Initialize-DatasetStack.ps1 and
  deploy/Submit-DatasetJob.ps1. Before the large dataset, run experiments/Initialize-LargeDataset.ps1.

  The script
    1. checks that the target index is the current write index and is empty, and that the job runs;
    2. builds the load generator;
    3. waits until a few seconds after a full minute, in this UTC hour if enough of it is left, else in the next;
    4. runs the load generator with the parameters of the article;
    5. waits until the last windows are stored and counts the documents;
    6. stops with an error if a pack was dropped or the alerts are in more than one UTC hour;
    7. cancels the Flink job, so that nothing writes to the index any more.

  Two timing rules matter:
    - The whole generation is inside one UTC hour. The aggregate groups records by meter, metadata
      block and hour, so a second hour would give more groups than the 5,000 of the article.
    - The generator starts a few seconds after a full minute. Every meter sends a pack every 30 s and
      the job uses windows of 60 s. A start in the second half of a minute would spread the packs over
      one more window and give more alerts. The seconds are a margin, because the clock of the
      containers can be a little behind the clock of Windows.
  The recorded generations gave 20,000 alerts, or 118,603 with -Large. The number follows from the fixed
  seed and from how the packs fall into the windows. The script stops with an error if it differs.

  The log goes to results/logs/.

.PARAMETER Minutes
  Duration of the generation. 4 for the main dataset, 24 with -Large.

.PARAMETER Large
  Generates the large dataset into the indices with the suffix -000002.

.PARAMETER OpenSearchUrl
  Address of OpenSearch.

.PARAMETER FlinkUrl
  Address of the Flink REST API.

.PARAMETER Bootstrap
  Address of Kafka for the load generator.

.PARAMETER DryRun
  Prints the commands and contacts nothing.

.EXAMPLE
  .\experiments\run\Run-DatasetGeneration.ps1

.EXAMPLE
  .\experiments\Initialize-LargeDataset.ps1
  .\experiments\run\Run-DatasetGeneration.ps1 -Large
#>
[CmdletBinding()]
param(
    [ValidateRange(1, 50)][int]$Minutes,
    [switch]$Large,
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [string]$FlinkUrl = 'http://127.0.0.1:8101',
    [string]$Bootstrap = '127.0.0.1:9112',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'Common.ps1')

if (-not $Minutes) { $Minutes = if ($Large) { 24 } else { 4 } }
$suffix = if ($Large) { '000002' } else { '000001' }
$detailedIndex = "provenance-detailed-$suffix"
$subgraphIndex = "provenance-subgraphs-$suffix"

# Time for the last 60 s windows and the sink before the first count, and between the two counts.
$drainSeconds = if ($Large) { 180 } else { 150 }
$recountSeconds = 60
$startMarginMinutes = 1
$neededMinutes = $Minutes + $startMarginMinutes + ($drainSeconds + $recountSeconds) / 60.0
if ($neededMinutes -gt 59) { throw "-Minutes $Minutes does not fit into one UTC hour." }

$project = Join-Path $script:RepoRoot 'src\experiments\shared\load-driver\PhD.ProvAging.LoadDriver.csproj'
$driverArguments = @(
    '--compression-factor', '1', '--meters', '5000', '--locations', '100', '--locations-per-region', '10',
    '--minutes', "$Minutes", '--pack-seconds', '30', '--profile-start', '2013-01-01T00:00:00Z', '--seed', '12345',
    '--anomaly-share', '0.02', '--anomaly-mode', 'sustained', '--anomaly-offset-min', '1',
    '--metadata-update-share', '0.05', '--metadata-update-min', '5', '--bootstrap', $Bootstrap
)

# Seven seconds after the next full minute, or after the start of the next hour when the rest of this hour is too short.
function Get-GenerationStart {
    param([Parameter(Mandatory)][DateTime]$Now, [Parameter(Mandatory)][double]$NeededMinutes)
    $offsetSeconds = 7
    $hour = $Now.Date.AddHours($Now.Hour)
    $start = $hour.AddMinutes($Now.Minute + 1).AddSeconds($offsetSeconds)
    if ($start.AddMinutes($NeededMinutes) -gt $hour.AddHours(1)) { $start = $hour.AddHours(1).AddSeconds($offsetSeconds) }
    return $start
}

# Runs a native program, logs its output and returns it. Programs may write warnings to stderr, so
# only the exit code decides.
function Invoke-Native {
    param([Parameter(Mandatory)][scriptblock]$Command, [Parameter(Mandatory)][string]$FailureMessage)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $output = & $Command 2>&1 | ForEach-Object { Write-Log $_; "$_" } }
    finally { $ErrorActionPreference = $previous }
    if ($LASTEXITCODE -ne 0) { throw "$FailureMessage (exit code $LASTEXITCODE)" }
    return $output
}

$reset = 'The dataset is not usable. Delete the stack with its data (docker compose -f deploy/docker-compose.yml down -v) and start again from "docker compose up".'
$countHoursBody = '{"size":0,"aggs":{"hours":{"date_histogram":{"field":"windowStart","fixed_interval":"1h","min_doc_count":1}}}}'

if ($DryRun) {
    $start = Get-GenerationStart -Now ([DateTime]::UtcNow) -NeededMinutes $neededMinutes
    Write-Command "Invoke-RestMethod $OpenSearchUrl/_alias/provenance-detailed-write   # write index must be $detailedIndex"
    Write-Command "Invoke-RestMethod $OpenSearchUrl/_alias/provenance-subgraphs-write   # write index must be $subgraphIndex"
    Write-Command "Invoke-RestMethod $OpenSearchUrl/$detailedIndex/_count   # must be 0"
    Write-Command "Invoke-RestMethod $FlinkUrl/jobs/overview   # one dataset job must be RUNNING"
    Write-Command "dotnet build $project"
    Write-Command "wait until $($start.ToString('yyyy-MM-ddTHH:mm:ssZ'))   # if started now; needs $neededMinutes minutes of one UTC hour"
    Write-Command "dotnet run --no-build --project $project -- $($driverArguments -join ' ')"
    Write-Command "wait $drainSeconds s; Invoke-RestMethod $OpenSearchUrl/$detailedIndex/_count; wait $recountSeconds s; count again"
    Write-Command "Invoke-RestMethod -Method Post $OpenSearchUrl/$detailedIndex/_search -Body '$countHoursBody'   # one hour expected"
    Write-Command "Invoke-RestMethod -Method Patch $FlinkUrl/jobs/<job-id>?mode=cancel"
    return
}

Start-Log -Name $(if ($Large) { 'dataset-large' } else { 'dataset-main' })

# 1. Preconditions
$prepare = if ($Large) { 'experiments/Initialize-LargeDataset.ps1' } else { 'deploy/Initialize-DatasetStack.ps1 and deploy/Submit-DatasetJob.ps1' }
foreach ($pair in @(@('provenance-detailed-write', $detailedIndex), @('provenance-subgraphs-write', $subgraphIndex))) {
    $writeIndex = Get-WriteIndex -OpenSearchUrl $OpenSearchUrl -Alias $pair[0]
    if ($writeIndex -ne $pair[1]) { throw "Alias '$($pair[0])' writes to '$writeIndex', expected '$($pair[1])'. Run $prepare first." }
}
$before = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index $detailedIndex
if ($before -ne 0) { throw "'$detailedIndex' already holds $before documents. A second generation would mix two datasets." }
$deadline = (Get-Date).AddMinutes(2)
while ($true) {
    $jobs = @(Get-DatasetJob -FlinkUrl $FlinkUrl)
    if ($jobs.Count -eq 1 -and $jobs[0].state -eq 'RUNNING' -and $jobs[0].tasks.running -eq $jobs[0].tasks.total) { break }
    if ($jobs.Count -ne 1 -or (Get-Date) -gt $deadline) {
        throw "Expected exactly one running dataset job on $FlinkUrl, found: $(@($jobs | ForEach-Object { "$($_.name) $($_.state)" }) -join ', '). Run $prepare first."
    }
    Start-Sleep -Seconds 2
}

# 2. Build before the wait, so that the generator starts at once
Invoke-Native -FailureMessage 'The build of the load generator failed.' -Command { dotnet build $project } | Out-Null

# 3. Wait for the start
$start = Get-GenerationStart -Now ([DateTime]::UtcNow) -NeededMinutes $neededMinutes
Write-Log "generation starts at $($start.ToString('yyyy-MM-ddTHH:mm:ssZ'))"
while ([DateTime]::UtcNow -lt $start) { Start-Sleep -Milliseconds 500 }

# 4. Generate
Write-Log "command: dotnet run --no-build --project $project -- $($driverArguments -join ' ')"
$output = Invoke-Native -FailureMessage 'The load generator failed.' -Command { dotnet run --no-build --project $project -- @driverArguments }
if (@($output | Where-Object { $_ -match '^LOADDRIVER_DROPPED 0\s*$' }).Count -ne 1) {
    throw "The load generator dropped packs or did not report the number of dropped packs. $reset"
}

# 5. Count
Write-Log "waiting $drainSeconds s for the last windows"
Start-Sleep -Seconds $drainSeconds
$count = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index $detailedIndex
Write-Log "documents after $drainSeconds s: $count"
$attempt = 0
while ($true) {
    Start-Sleep -Seconds $recountSeconds
    $again = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index $detailedIndex
    Write-Log "documents after another $recountSeconds s: $again"
    if ($again -eq $count) { break }
    $count = $again
    $attempt++
    if ($attempt -ge 5) { throw "The number of documents in '$detailedIndex' does not settle." }
}
if ($count -lt 1) { throw "No documents in '$detailedIndex'. Check the Flink job at $FlinkUrl." }

# 6. One hour only
$hours = @((Invoke-Json -Method Post -Uri "$OpenSearchUrl/$detailedIndex/_search" -Body $countHoursBody).aggregations.hours.buckets)
if ($hours.Count -ne 1) { throw "The alerts are in $($hours.Count) UTC hours, expected 1. $reset" }

# 7. Nothing may write to the index from now on
Stop-DatasetJob -FlinkUrl $FlinkUrl

$blocks = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index $subgraphIndex
Write-Log "DATASET_READY $detailedIndex documents=$count, $subgraphIndex documents=$blocks, packs dropped=0"
$expected = if ($Large -and $Minutes -eq 24) { 118603 } elseif (-not $Large -and $Minutes -eq 4) { 20000 } else { $null }
if ($null -ne $expected -and $count -ne $expected) {
    throw "The dataset has $count alerts, the article has $expected. Some packs fell into other windows or were lost. $reset"
}
