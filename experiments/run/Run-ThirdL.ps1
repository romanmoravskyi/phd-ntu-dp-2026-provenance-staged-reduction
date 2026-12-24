<#
.SYNOPSIS
  Runs the third repetition of arm L on the main dataset.

.DESCRIPTION
  The plan of the experiment asks for a third repetition when the first two differ by more than the
  measurement spread of the calibration. In the article they did. Start this script after
  Run-MainRun-Queue.ps1 has finished, so that two arms never run at the same time.

  Results: results/<date>-main/l-rep3/, log: results/logs/. Duration: about 33 minutes.

.PARAMETER PreregCommit
  Commit that is recorded in every manifest. The default is the commit of this repository that holds
  docs/preregistration.md.

.PARAMETER CampaignDate
  Date prefix of the main campaign, yyyy-MM-dd. Pass the date on which Run-MainRun-Queue.ps1 was started
  when it is not today.

.PARAMETER TombstoneIndex
  Index for the tombstones, the same as in the main queue.

.PARAMETER OpenSearchUrl
  Address of OpenSearch.

.PARAMETER DryRun
  Prints the commands and contacts nothing.

.EXAMPLE
  .\experiments\run\Run-ThirdL.ps1 -CampaignDate 2026-09-02
#>
[CmdletBinding()]
param(
    [string]$PreregCommit,
    [ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$CampaignDate = (Get-Date).ToString('yyyy-MM-dd'),
    [string]$TombstoneIndex = 'provenance-tombstones',
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'Common.ps1')
$PreregCommit = Resolve-PreregCommit $PreregCommit

if (-not $DryRun) {
    foreach ($runId in 'l-rep1', 'l-rep2') {
        $manifest = Join-Path $script:RepoRoot "results\$CampaignDate-main\$runId\manifest.json"
        if (-not (Test-RunCompleted -Manifest $manifest)) {
            throw "No completed run at $manifest. Finish Run-MainRun-Queue.ps1 first, or pass its start date as -CampaignDate."
        }
    }
}
Start-Log -Name 'third-l'

$count = Resolve-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000001'
Invoke-Arm -Arm L -Rep 3 -Campaign main -Dataset '000001' -DocCount $count -TombstoneIndex $TombstoneIndex `
    -CampaignDate $CampaignDate -PreregCommit $PreregCommit -OpenSearchUrl $OpenSearchUrl
if (-not $DryRun) {
    Write-StorageRatio -RunDir (Join-Path $script:RepoRoot "results\$CampaignDate-main\l-rep3")
    Write-Log "QUEUE_DONE $(Get-UtcNowText)"
}
