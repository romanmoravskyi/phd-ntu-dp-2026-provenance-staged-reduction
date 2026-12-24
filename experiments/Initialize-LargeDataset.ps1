<#
.SYNOPSIS
  Prepares the indices and the Flink job for the large dataset.

.DESCRIPTION
  The large dataset is used only to measure the cost of the transitions. It goes to its own indices,
  provenance-detailed-000002 and provenance-subgraphs-000002. The main dataset in the -000001 indices
  is not changed. Run this script after the main dataset has been generated and before
  Run-DatasetGeneration.ps1 -Large.

  Steps:
    1. Cancel the Flink dataset job if one is running.
    2. Roll over provenance-detailed-write. This creates provenance-detailed-000002.
    3. Create provenance-subgraphs-000002 and move the alias provenance-subgraphs-write to it.
    4. Submit the Flink job again.

  Why the job is submitted again: it remembers in memory which shared metadata blocks it has already
  written and does not write them a second time. A job from the main dataset would leave known blocks
  out of the new index. A new job starts with an empty memory. It continues the readings after the
  last committed Kafka offset, so it does not store the main dataset again.

  The script can be run again. It does only the steps that are missing, and changes nothing when the
  large dataset is already there.

.PARAMETER OpenSearchUrl
  Address of OpenSearch.

.PARAMETER FlinkUrl
  Address of the Flink REST API.

.PARAMETER DryRun
  Prints the commands and contacts nothing.

.EXAMPLE
  .\experiments\Initialize-LargeDataset.ps1 -DryRun

.EXAMPLE
  .\experiments\Initialize-LargeDataset.ps1
#>
[CmdletBinding()]
param(
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [string]$FlinkUrl = 'http://127.0.0.1:8101',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'run\Common.ps1')

$detailedAlias = 'provenance-detailed-write'
$subgraphAlias = 'provenance-subgraphs-write'
$submitScript = Join-Path $script:RepoRoot 'deploy\Submit-DatasetJob.ps1'
$moveAliasBody = '{"actions":[' +
    '{"remove":{"index":"provenance-subgraphs-000001","alias":"provenance-subgraphs-write"}},' +
    '{"add":{"index":"provenance-subgraphs-000002","alias":"provenance-subgraphs-write","is_write_index":true}}]}'

if ($DryRun) {
    Write-Command "Invoke-RestMethod $FlinkUrl/jobs/overview   # find a running dataset job"
    Write-Command "Invoke-RestMethod -Method Patch $FlinkUrl/jobs/<job-id>?mode=cancel"
    Write-Command "Invoke-RestMethod -Method Post $OpenSearchUrl/$detailedAlias/_rollover   # creates provenance-detailed-000002"
    Write-Command "Invoke-RestMethod -Method Put $OpenSearchUrl/provenance-subgraphs-000002"
    Write-Command "Invoke-RestMethod -Method Post $OpenSearchUrl/_aliases -ContentType application/json -Body '$moveAliasBody'"
    Write-Command '.\deploy\Submit-DatasetJob.ps1'
    return
}

function Get-CreationTime {
    param([Parameter(Mandatory)][string]$Index)
    return [long](Invoke-Json -Uri "$OpenSearchUrl/$Index/_settings").$Index.settings.index.creation_date
}

Start-Log -Name 'initialize-large'

# Read the state first; stop before any change when it is not one that this script can continue from.
$detailedWrite = Get-WriteIndex -OpenSearchUrl $OpenSearchUrl -Alias $detailedAlias
$subgraphWrite = Get-WriteIndex -OpenSearchUrl $OpenSearchUrl -Alias $subgraphAlias
if ($null -eq $detailedWrite -or $null -eq $subgraphWrite) {
    throw "The aliases '$detailedAlias' and '$subgraphAlias' do not exist. Run deploy/Initialize-DatasetStack.ps1 and generate the main dataset first."
}
if ($detailedWrite -notin @('provenance-detailed-000001', 'provenance-detailed-000002')) {
    throw "'$detailedAlias' writes to '$detailedWrite', expected provenance-detailed-000001 or -000002."
}
if ($subgraphWrite -notin @('provenance-subgraphs-000001', 'provenance-subgraphs-000002')) {
    throw "'$subgraphAlias' writes to '$subgraphWrite', expected provenance-subgraphs-000001 or -000002."
}
if ((Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000001') -eq 0) {
    throw "'provenance-detailed-000001' is empty. Generate the main dataset first (experiments/run/Run-DatasetGeneration.ps1)."
}
if ($detailedWrite -eq 'provenance-detailed-000002') {
    $existing = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000002'
    if ($existing -gt 0) {
        Write-Log "provenance-detailed-000002 already holds $existing documents. Nothing to do."
        return
    }
}

# A job that started after both indices were created has an empty memory and can stay.
$jobs = @(Get-DatasetJob -FlinkUrl $FlinkUrl)
if ($jobs.Count -eq 1 -and $detailedWrite -eq 'provenance-detailed-000002' -and $subgraphWrite -eq 'provenance-subgraphs-000002') {
    $newest = [Math]::Max((Get-CreationTime 'provenance-detailed-000002'), (Get-CreationTime 'provenance-subgraphs-000002'))
    if ([long]$jobs[0].'start-time' -gt $newest) {
        Write-Log "Everything is prepared, job $($jobs[0].jid) is running. Nothing to do."
        return
    }
}

# 1. Stop the job, so that nothing is written while the aliases move
Stop-DatasetJob -FlinkUrl $FlinkUrl

# 2. Detailed records
if ($detailedWrite -eq 'provenance-detailed-000001') {
    $answer = Invoke-Json -Method Post -Uri "$OpenSearchUrl/$detailedAlias/_rollover"
    if (-not $answer.rolled_over -or $answer.new_index -ne 'provenance-detailed-000002') {
        throw "The rollover did not create provenance-detailed-000002: $($answer | ConvertTo-Json -Compress)"
    }
    Write-Log 'rolled over: provenance-detailed-write now writes to provenance-detailed-000002'
}
else { Write-Log 'provenance-detailed-write already writes to provenance-detailed-000002' }

# 3. Shared metadata blocks. The mapping comes from the index template.
if ($subgraphWrite -eq 'provenance-subgraphs-000001') {
    if ($null -eq (Invoke-Json -Uri "$OpenSearchUrl/provenance-subgraphs-000002" -AllowNotFound)) {
        Invoke-Json -Method Put -Uri "$OpenSearchUrl/provenance-subgraphs-000002" | Out-Null
        Write-Log 'created provenance-subgraphs-000002'
    }
    $answer = Invoke-Json -Method Post -Uri "$OpenSearchUrl/_aliases" -Body $moveAliasBody
    if (-not $answer.acknowledged) { throw "OpenSearch did not move the alias '$subgraphAlias'." }
    Write-Log 'moved: provenance-subgraphs-write now writes to provenance-subgraphs-000002'
}
else { Write-Log 'provenance-subgraphs-write already writes to provenance-subgraphs-000002' }

# 4. A new job with an empty memory
& $submitScript | ForEach-Object { Write-Log $_ }
$deadline = (Get-Date).AddMinutes(2)
while (@(Get-DatasetJob -FlinkUrl $FlinkUrl | Where-Object { $_.state -eq 'RUNNING' }).Count -ne 1) {
    if ((Get-Date) -gt $deadline) { throw "The dataset job is not running after 2 minutes. See $FlinkUrl." }
    Start-Sleep -Seconds 2
}
Write-Log 'LARGE_DATASET_PREPARED Next: experiments/run/Run-DatasetGeneration.ps1 -Large'
