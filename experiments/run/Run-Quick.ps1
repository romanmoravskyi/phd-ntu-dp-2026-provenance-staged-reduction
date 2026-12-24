<#
.SYNOPSIS
  Short check of the method: arm K and one run of arm L on the main dataset.

.DESCRIPTION
  Shows all three transitions of the staged reduction and the storage ratios, without the baselines,
  the repetitions and the large dataset. The parameters are those of the article.

  The tombstone goes to the index scratch-quick-tombstones, which is deleted before the run. The main
  runs are not affected.

  Results: results/<date>-quick/, log: results/logs/. Duration: about 34 minutes.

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
  .\experiments\run\Run-Quick.ps1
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
Start-Log -Name 'quick'

$scratch = 'scratch-quick-tombstones'
$count = Resolve-DocCount -OpenSearchUrl $OpenSearchUrl -Index 'provenance-detailed-000001'
$firstL = Join-Path $script:RepoRoot "results\$CampaignDate-quick\l-rep1\manifest.json"
if ($DryRun -or -not (Test-RunCompleted -Manifest $firstL)) { Remove-ScratchIndex -OpenSearchUrl $OpenSearchUrl -Index $scratch }
foreach ($arm in 'K', 'L') {
    Invoke-Arm -Arm $arm -Rep 1 -Campaign quick -Dataset '000001' -DocCount $count -TombstoneIndex $scratch `
        -CampaignDate $CampaignDate -PreregCommit $PreregCommit -OpenSearchUrl $OpenSearchUrl
}
if ($DryRun) { return }

Write-StorageRatio -RunDir (Join-Path $script:RepoRoot "results\$CampaignDate-quick\l-rep1")
Write-Log "QUICK_DONE $(Get-UtcNowText)"
