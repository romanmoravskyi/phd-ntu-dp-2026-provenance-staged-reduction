<#
.SYNOPSIS
  Runs the main experiment of the article: K, L, D, O, L again, and L on the large dataset.

.DESCRIPTION
  The arms run one after another and never at the same time. The thresholds are 10, 20 and 30 minutes.
  The first five runs use the main dataset, the last one the large dataset. The number of
  documents is read from the index before the first run.

  The queue stops at the first run that does not complete. When it is started again with the same
  -CampaignDate, completed runs are skipped.

  Results: results/<date>-main/ and results/<date>-main-large/, logs: results/logs/.
  Duration: about 1 hour 35 minutes, plus 33 minutes for the large dataset.

  After the queue, run Run-ThirdL.ps1: the article reports three repetitions of L.

.PARAMETER SkipLarge
  Leaves out the run on the large dataset.

.PARAMETER Rehearsal
  Runs arm L once before the queue, as a trial. Its tombstone goes to a scratch index that is deleted
  afterwards. Results: results/<date>-rehearsal/. Adds about 33 minutes.

.PARAMETER PreregCommit
  Commit that is recorded in every manifest. The default is the commit of this repository that holds
  docs/preregistration.md.

.PARAMETER CampaignDate
  Date prefix of the result directory, yyyy-MM-dd. The default is today. To continue a stopped queue on
  a later day, pass the date of its start.

.PARAMETER TombstoneIndex
  Index for the tombstones. It must not exist before the first run of L, because the tombstone size of
  that run is compared with the aggregate.

.PARAMETER OpenSearchUrl
  Address of OpenSearch.

.PARAMETER DryRun
  Prints the commands and contacts nothing.

.EXAMPLE
  .\experiments\run\Run-MainRun-Queue.ps1 -DryRun

.EXAMPLE
  .\experiments\run\Run-MainRun-Queue.ps1 -SkipLarge
#>
[CmdletBinding()]
param(
    [switch]$SkipLarge,
    [switch]$Rehearsal,
    [string]$PreregCommit,
    [ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$CampaignDate = (Get-Date).ToString('yyyy-MM-dd'),
    [string]$TombstoneIndex = 'provenance-tombstones',
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'Common.ps1')
$PreregCommit = Resolve-PreregCommit $PreregCommit
Start-Log -Name 'main-run-queue'

$common = @{ CampaignDate = $CampaignDate; PreregCommit = $PreregCommit; OpenSearchUrl = $OpenSearchUrl }
$mainCount = Resolve-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000001'
if (-not $SkipLarge) {
    # Checked now, so that a missing large dataset does not stop the queue after an hour and a half.
    $largeCount = Resolve-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000002'
}

$firstL = Join-Path $script:RepoRoot "results\$CampaignDate-main\l-rep1\manifest.json"
if ($DryRun) { Write-Command "Invoke-RestMethod $OpenSearchUrl/$TombstoneIndex   # must not exist yet" }
elseif (-not (Test-RunCompleted -Manifest $firstL) -and $null -ne (Invoke-Json -Uri "$OpenSearchUrl/$TombstoneIndex" -AllowNotFound)) {
    throw ("Index '$TombstoneIndex' already exists, so the tombstone size of the first L run would include older " +
           "tombstones. Pass another -TombstoneIndex, or delete the index if you do not need it.")
}

if ($Rehearsal) {
    $scratch = 'scratch-rehearsal-tombstones'
    Remove-ScratchIndex -OpenSearchUrl $OpenSearchUrl -Index $scratch
    Invoke-Arm -Arm L -Rep 1 -Campaign rehearsal -Dataset '000001' -DocCount $mainCount -TombstoneIndex $scratch @common
    Remove-ScratchIndex -OpenSearchUrl $OpenSearchUrl -Index $scratch
}

foreach ($run in @(@('K', 1), @('L', 1), @('D', 1), @('O', 1), @('L', 2))) {
    Invoke-Arm -Arm $run[0] -Rep $run[1] -Campaign main -Dataset '000001' -DocCount $mainCount -TombstoneIndex $TombstoneIndex @common
}
if (-not $SkipLarge) {
    Invoke-Arm -Arm L -Rep 1 -Campaign main-large -Dataset '000002' -DocCount $largeCount -TombstoneIndex $TombstoneIndex @common
}

if (-not $DryRun) {
    foreach ($runId in 'l-rep1', 'l-rep2') {
        Write-StorageRatio -RunDir (Join-Path $script:RepoRoot "results\$CampaignDate-main\$runId")
    }
}
if (-not $DryRun) { Write-Log "QUEUE_DONE $(Get-UtcNowText). Next: experiments/run/Run-ThirdL.ps1 -CampaignDate $CampaignDate" }
