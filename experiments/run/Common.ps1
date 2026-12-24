# Functions shared by the run scripts and by experiments/Initialize-LargeDataset.ps1.
# Dot-source this file; it does nothing on its own.
#
# The calling script sets $DryRun. In a dry run Resolve-DocCount, Remove-ScratchIndex and Invoke-Arm
# print the command and contact nothing. The other functions that send requests do not check $DryRun, so
# the scripts do not call them in a dry run.

$script:RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$script:LogFile = $null

# Log files go to results/logs/, which git ignores.
function Start-Log {
    param([Parameter(Mandatory)][string]$Name)
    if ($DryRun) { return }
    $dir = Join-Path $script:RepoRoot 'results\logs'
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    $stamp = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssZ')
    $script:LogFile = Join-Path $dir "$Name-$stamp.log"
    Write-Log "log file: $($script:LogFile)"
}

function Write-Log {
    param([Parameter(ValueFromPipeline)]$Message)
    process {
        $line = "$Message"
        Write-Host $line
        if ($script:LogFile) { [System.IO.File]::AppendAllText($script:LogFile, $line + "`r`n") }
    }
}

function Write-Command { param([string]$Text) Write-Host "DRYRUN> $Text" }

function Get-UtcNowText { return [DateTime]::UtcNow.ToString('o') }

# One HTTP request that expects JSON. Returns $null on HTTP 404 when -AllowNotFound is given.
function Invoke-Json {
    param(
        [ValidateSet('Get', 'Put', 'Post', 'Patch', 'Delete')][string]$Method = 'Get',
        [Parameter(Mandatory)][string]$Uri,
        [string]$Body,
        [switch]$AllowNotFound
    )
    $request = @{ Method = $Method; Uri = $Uri; UseBasicParsing = $true; TimeoutSec = 60 }
    if ($Body) { $request.Body = $Body; $request.ContentType = 'application/json' }
    try { return Invoke-RestMethod @request }
    catch {
        $status = $null
        try { $status = [int]$_.Exception.Response.StatusCode } catch { }
        if ($AllowNotFound -and $status -eq 404) { return $null }
        if ($null -eq $status) { throw "No answer from $Uri. Is the stack running (docker compose -f deploy/docker-compose.yml up -d)? $($_.Exception.Message)" }
        throw "$Method $Uri failed with HTTP ${status}: $($_.ErrorDetails.Message)"
    }
}

function Get-DocCount {
    param([Parameter(Mandatory)][string]$OpenSearchUrl, [Parameter(Mandatory)][string]$Index)
    $answer = Invoke-Json -Uri "$OpenSearchUrl/$Index/_count" -AllowNotFound
    if ($null -eq $answer) { throw "Index '$Index' does not exist on $OpenSearchUrl." }
    return [long]$answer.count
}

# The index that receives the writes of an alias, or $null when the alias does not exist.
function Get-WriteIndex {
    param([Parameter(Mandatory)][string]$OpenSearchUrl, [Parameter(Mandatory)][string]$Alias)
    $answer = Invoke-Json -Uri "$OpenSearchUrl/_alias/$Alias" -AllowNotFound
    if ($null -eq $answer) { return $null }
    foreach ($index in $answer.PSObject.Properties) {
        if ($index.Value.aliases.$Alias.is_write_index) { return $index.Name }
    }
    throw "Alias '$Alias' has no write index."
}

# Dataset jobs that are not finished, from the Flink REST API.
function Get-DatasetJob {
    param([Parameter(Mandatory)][string]$FlinkUrl)
    $overview = Invoke-Json -Uri "$FlinkUrl/jobs/overview"
    return @($overview.jobs | Where-Object {
        $_.name -like 'URD-storage-provenance-*' -and $_.state -notin @('CANCELED', 'FAILED', 'FINISHED')
    })
}

# Cancels every dataset job, so that nothing writes to the provenance indices any more.
function Stop-DatasetJob {
    param([Parameter(Mandatory)][string]$FlinkUrl)
    foreach ($job in (Get-DatasetJob -FlinkUrl $FlinkUrl)) {
        Write-Log "cancelling Flink job $($job.jid) ($($job.name))"
        Invoke-Json -Method Patch -Uri "$FlinkUrl/jobs/$($job.jid)?mode=cancel" | Out-Null
    }
    $deadline = (Get-Date).AddMinutes(2)
    while (@(Get-DatasetJob -FlinkUrl $FlinkUrl).Count -gt 0) {
        if ((Get-Date) -gt $deadline) { throw "A dataset job is still not cancelled after 2 minutes. See $FlinkUrl." }
        Start-Sleep -Seconds 2
    }
    Write-Log 'no dataset job is running'
}

# The commit that is recorded in every manifest: the one that holds docs/preregistration.md.
function Resolve-PreregCommit {
    param([string]$PreregCommit)
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $head = git -C $script:RepoRoot rev-parse HEAD 2>$null
        $commit = git -C $script:RepoRoot log -1 --format=%H -- docs/preregistration.md 2>$null
    }
    catch { $head = $null; $commit = $null }
    finally { $ErrorActionPreference = $previous }
    if (-not $head -and -not $DryRun) { throw 'The run scripts need Git and a git clone of the repository, not a downloaded archive.' }
    if ($PreregCommit) { return $PreregCommit }
    if ($commit) { return "$commit".Trim() }
    if ($DryRun) { return '<commit-of-docs/preregistration.md>' }
    throw 'No commit holds docs/preregistration.md. Pass -PreregCommit <hash>.'
}

# Number of documents in a dataset index. The harness checks it again before each run.
function Resolve-DocCount {
    param([Parameter(Mandatory)][string]$OpenSearchUrl, [Parameter(Mandatory)][string]$Index)
    if ($DryRun) {
        Write-Command "Invoke-RestMethod $OpenSearchUrl/$Index/_count"
        return "<count-of-$Index>"
    }
    $count = Get-DocCount -OpenSearchUrl $OpenSearchUrl -Index $Index
    if ($count -lt 1) { throw "Index '$Index' is empty. Generate the dataset first (experiments/run/Run-DatasetGeneration.ps1)." }
    Write-Log "$Index holds $count documents"
    return $count
}

# Deletes a tombstone index that is used for trial runs only. The tombstones of the main runs stay.
function Remove-ScratchIndex {
    param([Parameter(Mandatory)][string]$OpenSearchUrl, [Parameter(Mandatory)][string]$Index)
    if ($Index -notlike 'scratch-*') { throw "Refusing to delete '$Index': only scratch-* indices may be deleted." }
    if ($DryRun) { Write-Command "Invoke-RestMethod -Method Delete $OpenSearchUrl/$Index   # if it exists"; return }
    if ($null -ne (Invoke-Json -Method Delete -Uri "$OpenSearchUrl/$Index" -AllowNotFound)) { Write-Log "deleted $Index" }
}

# Runs one arm with the parameters of the article and stops when it does not complete.
# A run that is already complete in the same campaign is skipped, so a stopped queue can be started again.
function Invoke-Arm {
    param(
        [Parameter(Mandatory)][ValidateSet('K', 'L', 'D', 'O')][string]$Arm,
        [Parameter(Mandatory)][int]$Rep,
        [Parameter(Mandatory)][string]$Campaign,
        [Parameter(Mandatory)][string]$CampaignDate,
        [Parameter(Mandatory)][ValidateSet('000001', '000002')][string]$Dataset,
        [Parameter(Mandatory)]$DocCount,
        [Parameter(Mandatory)][string]$TombstoneIndex,
        [Parameter(Mandatory)][string]$PreregCommit,
        [Parameter(Mandatory)][string]$OpenSearchUrl
    )
    $harness = Join-Path $script:RepoRoot 'experiments\Run-Aging-Arm.ps1'
    $parameters = [ordered]@{
        Arm = $Arm; Rep = $Rep; Campaign = $Campaign; PreregCommit = $PreregCommit
        SourceIndex = "provenance-detailed-$Dataset"; SubgraphIndex = "provenance-subgraphs-$Dataset"
        ExpectedDocCount = $DocCount; AttributionField = 'subgraph-only'; RegisterField = 'per-alert'
        AgeR1 = '10m'; AgeR2 = '20m'; AgeR3 = '30m'
        TombstoneIndex = $TombstoneIndex; CampaignDate = $CampaignDate; OpenSearchUrl = $OpenSearchUrl
    }
    if ($DryRun) {
        $text = ($parameters.GetEnumerator() | ForEach-Object { "-$($_.Key) $($_.Value)" }) -join ' '
        Write-Command ".\experiments\Run-Aging-Arm.ps1 $text"
        return
    }
    $runId = "$($Arm.ToLowerInvariant())-rep$Rep"
    $runDir = Join-Path $script:RepoRoot "results\$CampaignDate-$Campaign\$runId"
    $manifest = Join-Path $runDir 'manifest.json'
    if (Test-RunCompleted -Manifest $manifest) {
        Write-Log "=== $Campaign $runId is already complete, skipped ($runDir)"
        return
    }
    if (Test-Path $runDir) {
        throw ("$runDir holds a run that did not complete. Move it away, delete the indices and the index " +
               "policies aging-$runId-* that it left in OpenSearch, and start again.")
    }
    Write-Log "=== $Campaign $runId start $(Get-UtcNowText)"
    $failure = $null
    try { & $harness @parameters *>&1 | ForEach-Object { Write-Log $_ } }
    catch { $failure = "$_"; Write-Log "ERROR: $failure" }
    Write-Log "=== $Campaign $runId end $(Get-UtcNowText)"
    if (-not (Test-RunCompleted -Manifest $manifest)) { throw "$Campaign $runId did not complete. $failure" }
}

function Test-RunCompleted {
    param([Parameter(Mandatory)][string]$Manifest)
    if (-not (Test-Path $Manifest)) { return $false }
    return (Get-Content $Manifest -Raw | ConvertFrom-Json).status -eq 'completed'
}

# Prints the storage ratios of one L run, from the first reading of each stored state. Later main runs
# add their tombstones to the same index, so the last ratio is printed only for a single tombstone.
function Write-StorageRatio {
    param([Parameter(Mandatory)][string]$RunDir)
    $bytes = @{}; $documents = @{}
    foreach ($state in 'detailed', 'summary', 'aggregate', 'tombstones') {
        $fields = @(Get-Content (Join-Path $RunDir "storage-$state.txt"))[0].Trim() -split '\s+'
        $documents[$state] = [long]$fields[-2]
        $bytes[$state] = [double]$fields[-1]
    }
    Write-Log "storage ratios of $RunDir (in brackets: the range fixed in advance for the article):"
    Write-Log ('  summary / detailed     {0:F4}   (0.4110 to 0.6166)' -f ($bytes.summary / $bytes.detailed))
    Write-Log ('  aggregate / summary    {0:F4}   (0.1276 to 0.1915)' -f ($bytes.aggregate / $bytes.summary))
    if ($documents.tombstones -eq 1) {
        Write-Log ('  tombstone / aggregate  {0:F5}  (0.00520 to 0.00779)' -f ($bytes.tombstones / $bytes.aggregate))
    }
}
