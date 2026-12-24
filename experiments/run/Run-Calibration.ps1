<#
.SYNOPSIS
  Runs the calibration: arms L, D, O and K once each on the main dataset.

.DESCRIPTION
  The calibration came before the main runs. The ranges in Table 1 of the article were computed from
  its arm L. It is not needed to repeat the main runs.

  The tombstone goes to the index scratch-calib-tombstones, which is deleted before the first run.
  The script stops at the first run that does not complete and skips completed runs when it is started
  again with the same -CampaignDate.

  Results: results/<date>-calibration/, log: results/logs/. Duration: about 1 hour.

.PARAMETER PreregCommit
  Commit that is recorded in every manifest. The default is the commit of this repository that holds
  docs/preregistration.md.

.PARAMETER CampaignDate
  Date prefix of the result directory, yyyy-MM-dd. The default is today. To continue a stopped queue on
  a later day, pass the date of its start.

.PARAMETER OpenSearchUrl
  Address of OpenSearch.

.PARAMETER DryRun
  Prints the commands and contacts nothing.

.EXAMPLE
  .\experiments\run\Run-Calibration.ps1
#>
[CmdletBinding()]
param(
    [string]$PreregCommit,
    [ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$CampaignDate = (Get-Date).ToString('yyyy-MM-dd'),
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'Common.ps1')
$PreregCommit = Resolve-PreregCommit $PreregCommit
Start-Log -Name 'calibration'

$scratch = 'scratch-calib-tombstones'
$count = Resolve-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000001'
$firstL = Join-Path $script:RepoRoot "results\$CampaignDate-calibration\l-rep1\manifest.json"
if ($DryRun -or -not (Test-RunCompleted -Manifest $firstL)) { Remove-ScratchIndex -OpenSearchUrl $OpenSearchUrl -Index $scratch }
foreach ($arm in 'L', 'D', 'O', 'K') {
    Invoke-Arm -Arm $arm -Rep 1 -Campaign calibration -Dataset '000001' -DocCount $count -TombstoneIndex $scratch `
        -CampaignDate $CampaignDate -PreregCommit $PreregCommit -OpenSearchUrl $OpenSearchUrl
}
if (-not $DryRun) { Write-Log "CALIBRATION_DONE $(Get-UtcNowText)" }
