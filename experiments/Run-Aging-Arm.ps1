<#
.SYNOPSIS
  Runs one arm and one repetition of the staged-reduction experiment.

.DESCRIPTION
  An arm is one way to treat stored provenance as it gets older:
    L  staged reduction: DETAILED --R1--> SUMMARY --R2--> AGGREGATE --R3--> NONE (one tombstone)
    K  nothing is reduced: no policy; gives the baseline size and the baseline query answers
    D  delete at age: the index is deleted at the age at which R1 runs in L
    O  summary only: R1, then nothing
  R1, R2 and R3 are the three transitions ("rungs" of the "ladder" in the comments and messages).

  PRE-REGISTRATION. The design and the parameters were fixed before the main runs in two documents,
  called "design-lock" and "parameter-lock" in this script and in the recorded data. They are not
  published in full. docs/preregistration.md is an excerpt; its table shows where the content of a
  cited section is. Short names used below:
    Rule A   which field of an alert document names its region (here none, only the shared block does)
    Rule B   whether values are split by type of reading (here not, they are kept per alert)
    Rule C   how values are compared. The plan fixed double, this script casts to 32-bit float
             (docs/preregistration.md, section 9, item 1)
    C0 to C5 the checks of the calibration that came before the main runs
    H2       the hypothesis that a reduced record gives a coarser answer, but never a wrong one
    Gate 2   a feasibility test before the design-lock; the default of -SettleSeconds comes from it
  Values that were left to the calibration are mandatory parameters without a default.

  -PreregCommit is mandatory and is written to manifest.json. The script cannot check that the hash
  names a pre-registration; it only makes sure that every run records one. When you repeat the
  experiment, pass the commit of this repository that holds docs/preregistration.md:
    git log -1 --format=%H -- docs/preregistration.md

  CLONES (design-lock section 3). L, D and O each work on their own clone of the dataset index. K
  reads the original. The original is never reduced and never deleted.

  ORDER (design-lock section 3). Only one arm may run at a time, so that CPU use can be attributed to
  it. The script runs one arm and refuses to start while a transform job is running on the cluster.
  The scripts in experiments/run/ call it in the right order.

  AGES. A clone gets a new index.creation_date, so the ISM condition min_index_age counts from the
  moment of cloning and not from the age of the dataset. The registered thresholds of 1, 2 and 3 days
  can therefore not be reached within a run. The registered shrink rule (design-lock section 7) allows
  smaller thresholds: pass -AgeR1, -AgeR2 and -AgeR3. The article used 10m, 20m and 30m. The ages are
  always real. Before a policy is attached, the script checks that the threshold can be reached
  within -MaxConditionWaitMinutes. The manifest records the thresholds used and whether they differ
  from the registered ones.

  TRANSITION R3 (design-lock section 1). ISM can delete an index but cannot write a tombstone. So this
  script computes and writes the tombstone document first, and then the ISM policy deletes the
  index. manifest.r3Mechanism records this.

  WHAT IS RECORDED (design-lock section 4): the size of each stored state (forcemerge to one segment,
  settle, _cat/indices?bytes=b, the same way for every state and arm, measured twice); document
  counts against the predicted group counts; the raw answers of the six queries on full detail,
  summary and aggregate, and of query 6 after R3;
  transform _explain and ISM explain/history (ISM works at a resolution of 1 minute); CPU use of the
  OpenSearch container during each transition, with a pause of 5 s between two samples.

.PARAMETER Arm
  L, K, D or O, see the description.

.PARAMETER Rep
  Number of the repetition within the campaign, from 1. Arm L is repeated once on a fresh clone. A
  third repetition is needed only if the first two differ by more than the measurement spread found
  in the calibration (design-lock section 3).

.PARAMETER Campaign
  Campaign name; becomes the <date>-<name> directory under results/.

.PARAMETER PreregCommit
  Mandatory. The commit that holds the pre-registration of this run; written to manifest.json. When
  you repeat the experiment, this is the commit of this repository that holds
  docs/preregistration.md. The recorded data name commits of a private repository instead.

.PARAMETER SourceIndex
  Mandatory, no default. The index with the generated detailed records, for example
  provenance-detailed-000001. It is never reduced and never deleted (design-lock section 3). For a
  trial on other data pass an index named scratch-harness-*.

.PARAMETER SubgraphIndex
  Mandatory, no default. The index with the shared metadata blocks that the sharedSubgraphRef values
  of the dataset point to, for example provenance-subgraphs-000001. It is not reduced (design-lock
  section 1); the script only reads it.

.PARAMETER ExpectedDocCount
  Mandatory, no default. The number of alert documents in the dataset, as counted after its
  generation. The script stops if the index holds another number, because the predicted group counts
  would then be wrong.

.PARAMETER AttributionField
  Mandatory, no default (Rule A, design-lock section 0). The field of the alert document that names
  the region or location, or 'subgraph-only' when this information is only in the shared metadata
  block. For the dataset of this repository it is 'subgraph-only'.

.PARAMETER RegisterField
  Mandatory, no default (Rule B, design-lock section 0). Pass 'per-alert': the dataset job keeps a
  single register (OBIS code), so records are not split by register. No other value is implemented,
  and the script refuses it.

.PARAMETER TombstoneIndex
  The index for tombstones. The default 'provenance-tombstones' is the registered name (design-lock
  section 1). Use another name for calibration and trials, so that their tombstones do not mix with
  those of the main runs.

.PARAMETER AgeR1
.PARAMETER AgeR2
.PARAMETER AgeR3
  Age thresholds of R1, R2 and R3 as ISM durations ('1d', '12h', '5m'). The defaults are the
  registered values 1d, 2d and 3d (design-lock section 7), which cannot be reached within a run; see
  AGES above. Smaller values are recorded in the manifest with thresholdsShrunk=true. Arm D uses AgeR1.

.PARAMETER OpenSearchUrl
  Address of OpenSearch. The default is the host port of deploy/docker-compose.yml.

.PARAMETER OpenSearchContainer
  Name of the OpenSearch container. The script samples its CPU use with docker stats and records its
  image in the manifest. The default is the name in deploy/docker-compose.yml. Arms L, D and O need
  the container; arm K has no CPU sampling.

.PARAMETER MaxConditionWaitMinutes
  Longest wait for one transition: until the age condition is true and the transition has finished.
  When it is exceeded, the run fails and the manifest says so.

.PARAMETER SettleSeconds
  Wait between _forcemerge and the size reading, 15 s by default. The design-lock (section 4) asks
  for a settle time but does not fix its length. The size is read twice, so that a remaining drift
  is visible.

.PARAMETER CampaignDate
  The yyyy-MM-dd prefix of the campaign directory. A script that runs several arms sets it once, so
  that a campaign that runs past midnight stays in one directory. The default is today.

.PARAMETER OutDir
  Explicit output directory for this run, overriding the default results/<date>-<campaign>/<runId>.

.EXAMPLE
  # Arm L with the thresholds of the article:
  $prereg = git log -1 --format=%H -- docs/preregistration.md
  .\experiments\Run-Aging-Arm.ps1 -Arm L -Rep 1 -Campaign main -PreregCommit $prereg `
      -SourceIndex provenance-detailed-000001 -SubgraphIndex provenance-subgraphs-000001 `
      -ExpectedDocCount 20000 -AttributionField subgraph-only -RegisterField per-alert `
      -AgeR1 10m -AgeR2 20m -AgeR3 30m
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('L', 'K', 'D', 'O')][string]$Arm,
    [Parameter(Mandatory)][int]$Rep,
    [Parameter(Mandatory)][string]$Campaign,
    [Parameter(Mandatory)][string]$PreregCommit,
    [Parameter(Mandatory)][string]$SourceIndex,
    [Parameter(Mandatory)][string]$SubgraphIndex,
    [Parameter(Mandatory)][int]$ExpectedDocCount,
    [Parameter(Mandatory)][string]$AttributionField,
    [Parameter(Mandatory)][string]$RegisterField,
    [string]$TombstoneIndex = 'provenance-tombstones',
    [string]$AgeR1 = '1d',
    [string]$AgeR2 = '2d',
    [string]$AgeR3 = '3d',
    [string]$OpenSearchUrl = 'http://127.0.0.1:9220',
    [string]$OpenSearchContainer = 'staged-opensearch-node',
    [int]$MaxConditionWaitMinutes = 30,
    [int]$SettleSeconds = 15,
    [ValidatePattern('^\d{4}-\d{2}-\d{2}$')][string]$CampaignDate = (Get-Date).ToString('yyyy-MM-dd'),
    [string]$OutDir
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

# --- Hard gate: no PreregCommit, no run. ----------------------------------------------------
# Mandatory already rejects a missing parameter; this also rejects an empty or whitespace value,
# which is how the gate gets defeated in practice (-PreregCommit "" or an unset variable).
if ([string]::IsNullOrWhiteSpace($PreregCommit)) {
    throw "Run-Aging-Arm.ps1 refuses to run without -PreregCommit <sha>. This script cannot verify " +
          "that the sha names a real pre-registration commit -- it only enforces that one is " +
          "recorded in the manifest.json of this run. Pass the commit of this repository that " +
          "holds docs/preregistration.md: git log -1 --format=%H -- docs/preregistration.md"
}

# --- Calibration-owned parameters: refuse emptiness and unimplemented resolutions. -----------
foreach ($pair in @(@('SourceIndex', $SourceIndex), @('SubgraphIndex', $SubgraphIndex),
                    @('AttributionField', $AttributionField), @('RegisterField', $RegisterField))) {
    if ([string]::IsNullOrWhiteSpace($pair[1])) {
        throw "PRECONDITION FAILED [parameter]: -$($pair[0]) is empty. It is a calibration/parameter-lock " +
              "value (design-lock sections 0, 7, 11) and has no default here."
    }
}
if ($RegisterField -ne 'per-alert') {
    throw "PRECONDITION FAILED [rule-b]: -RegisterField '$RegisterField' requests a per-register " +
          "dimension, which this script's R1/R2 transforms do NOT implement (grouping by register " +
          "changes every predicted group count). The dataset of this repository has a single OBIS " +
          "code, so pass 'per-alert'."
}
if ($ExpectedDocCount -lt 1) {
    throw "PRECONDITION FAILED [parameter]: -ExpectedDocCount must be a positive dataset document count."
}

# ============================================================================================
# Helpers
# ============================================================================================

# Native executables (docker) write harmless warnings to stderr. Windows PowerShell 5.1 wraps that
# stderr into a NativeCommandError, which $ErrorActionPreference = 'Stop' promotes to a terminating
# exception before the exit code can be checked. Same helper as deploy/Initialize-DatasetStack.ps1:
# run relaxed, judge success purely by $LASTEXITCODE.
function Invoke-NativeStep {
    param(
        [Parameter(Mandatory)][scriptblock]$Command,
        [Parameter(Mandatory)][string]$FailureMessage
    )
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $result = & $Command }
    finally { $ErrorActionPreference = $previousEap }
    if ($LASTEXITCODE -ne 0) { throw "$FailureMessage (exit code $LASTEXITCODE)" }
    return $result
}

# One HTTP wrapper for everything: returns the raw body string (verbatim artefact material) and
# throws loudly, naming the request, on any failure. -SaveTo writes the body verbatim to a file.
function Invoke-Os {
    param(
        [ValidateSet('GET', 'PUT', 'POST', 'HEAD', 'DELETE')][string]$Method = 'GET',
        [Parameter(Mandatory)][string]$Path,
        [string]$Body,
        [string]$SaveTo,
        [switch]$AllowNotFound   # returns $null on HTTP 404 instead of throwing
    )
    $uri = "$OpenSearchUrl$Path"
    try {
        $params = @{ Method = $Method; Uri = $uri; UseBasicParsing = $true; TimeoutSec = 120 }
        if ($Body) { $params.Body = $Body; $params.ContentType = 'application/json' }
        $resp = Invoke-WebRequest @params
        $content = $resp.Content
    }
    catch {
        $status = $null
        $errBody = $null
        try { $status = $_.Exception.Response.StatusCode.value__ } catch { }
        try { $errBody = $_.ErrorDetails.Message } catch { }
        if (-not $errBody) {
            # PowerShell 5.1 has already read the stream once; rewind before reading it again.
            try {
                $stream = $_.Exception.Response.GetResponseStream()
                if ($stream) {
                    if ($stream.CanSeek) { $stream.Position = 0 }
                    $errBody = (New-Object System.IO.StreamReader($stream)).ReadToEnd()
                }
            } catch { }
        }
        # ISM's explain endpoint answers HTTP 400 "no documents to get", not 404, for an index that no
        # longer exists. That is the expected state right after a policy delete (rung R3, arm D), and
        # the 400 body is the evidence that nothing is managed any more. So under -AllowNotFound it is
        # saved as it is (when -SaveTo is given) and treated as not found.
        $ismGone = ($status -eq 400 -and $Path -like '/_plugins/_ism/explain/*' -and "$errBody" -match 'no documents to get')
        if ($AllowNotFound -and ($status -eq 404 -or $ismGone)) {
            if ($SaveTo -and $errBody) { [System.IO.File]::WriteAllText($SaveTo, [string]$errBody) }
            return $null
        }
        throw "OpenSearch request failed: $Method $uri -> HTTP $status : $($_.Exception.Message) $errBody"
    }
    if ($SaveTo) { [System.IO.File]::WriteAllText($SaveTo, [string]$content) }
    return $content
}

function Invoke-OsJson {
    param(
        [ValidateSet('GET', 'PUT', 'POST', 'HEAD', 'DELETE')][string]$Method = 'GET',
        [Parameter(Mandatory)][string]$Path,
        [string]$Body,
        [string]$SaveTo,
        [switch]$AllowNotFound
    )
    $raw = Invoke-Os -Method $Method -Path $Path -Body $Body -SaveTo $SaveTo -AllowNotFound:$AllowNotFound
    if ($null -eq $raw) { return $null }
    return $raw | ConvertFrom-Json
}

# ISM duration string ('1d','12h','5m','30s') -> milliseconds. Only these units; anything else is
# refused rather than guessed.
function ConvertTo-Millis {
    param([Parameter(Mandatory)][string]$Duration)
    if ($Duration -notmatch '^(\d+)(d|h|m|s)$') {
        throw "PRECONDITION FAILED [age-format]: '$Duration' is not a supported ISM age (use <n>d|h|m|s)."
    }
    $n = [long]$Matches[1]
    switch ($Matches[2]) {
        'd' { return $n * 86400000 }
        'h' { return $n * 3600000 }
        'm' { return $n * 60000 }
        's' { return $n * 1000 }
    }
}

function Get-IndexCreationDateMs {
    param([Parameter(Mandatory)][string]$Index)
    $settings = Invoke-OsJson -Path "/$Index/_settings"
    return [long]$settings.$Index.settings.index.creation_date
}

function Get-IndexDocCount {
    param([Parameter(Mandatory)][string]$Index)
    $r = Invoke-OsJson -Path "/$Index/_count"
    return [long]$r.count
}

# Exact distinct/group counting via paginated composite aggregation -- no terms-agg size cap, so
# nothing is silently sampled (hard rule: no silent capping).
function Get-CompositeGroupCount {
    param(
        [Parameter(Mandatory)][string]$Index,
        [Parameter(Mandatory)][string]$SourcesJson   # the composite "sources" array, as JSON
    )
    $count = [long]0
    $after = $null
    while ($true) {
        $afterClause = if ($after) { ",""after"":$after" } else { '' }
        $body = "{""size"":0,""aggs"":{""g"":{""composite"":{""size"":1000,""sources"":$SourcesJson$afterClause}}}}"
        $r = Invoke-OsJson -Method POST -Path "/$Index/_search" -Body $body
        $buckets = @($r.aggregations.g.buckets)
        $count += $buckets.Count
        if ($buckets.Count -lt 1000) { break }
        $after = ($r.aggregations.g.after_key | ConvertTo-Json -Compress -Depth 5)
    }
    return $count
}

function Write-Step { param([string]$Msg) Write-Host ("[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $Msg) }

# StrictMode-safe property read on ConvertFrom-Json objects: $null when the property is absent.
function Get-Prop {
    param([Parameter(Mandatory)]$Object, [Parameter(Mandatory)][string]$Name)
    $p = $Object.PSObject.Properties[$Name]
    if ($null -ne $p) { return $p.Value } else { return $null }
}

function Fail-Precondition {
    param([Parameter(Mandatory)][string]$Check, [Parameter(Mandatory)][string]$Detail)
    throw "PRECONDITION FAILED [$Check]: $Detail"
}

# ============================================================================================
# Run identity (directory created only AFTER preflight passes -- a failed precondition must not
# leave a results directory that could be mistaken for a run).
# ============================================================================================
$RepoRoot = Split-Path -Parent $PSScriptRoot
$RunId = "{0}-rep{1}" -f $Arm.ToLowerInvariant(), $Rep
$CampaignSlug = "{0}-{1}" -f $CampaignDate, $Campaign
$RunDir = if ($OutDir) { $OutDir } else { Join-Path $RepoRoot (Join-Path 'results' (Join-Path $CampaignSlug $RunId)) }

# Run-scoped index names. Derived, deterministic, recorded in the manifest. A scratch-harness-*
# dataset keeps every run index inside the scratch-harness- namespace (the only namespace scratch
# exercises may create in).
$NamePrefix = if ($SourceIndex -like 'scratch-harness-*') { "scratch-harness-aging-$RunId" } else { "aging-$RunId" }
$CloneIndex     = "$NamePrefix-detailed"
$SummaryIndex   = "$NamePrefix-summary"
$AggregateIndex = "$NamePrefix-aggregate"
$PolicyR1 = "$NamePrefix-r1"
$PolicyR2 = "$NamePrefix-r2"
$PolicyR3 = "$NamePrefix-r3"
$PolicyD  = "$NamePrefix-delete"

# Deletion guard: the ONLY indices this run may ever delete are the ones it created itself, and the
# tombstone index and the dataset/subgraph indices are never deletable even then.
$script:CreatedIndices = New-Object System.Collections.Generic.List[string]
$script:CreatedPolicies = New-Object System.Collections.Generic.List[string]
$script:DeletedIndices = New-Object System.Collections.Generic.List[string]
function Remove-RunIndex {
    param([Parameter(Mandatory)][string]$Index, [Parameter(Mandatory)][string]$Why)
    if (-not $script:CreatedIndices.Contains($Index)) {
        throw "REFUSED index deletion of '$Index' ($Why): not created by this run. The dataset " +
              "original and everything not run-scoped are never deleted (design-lock sections 1, 3)."
    }
    if ($Index -in @($SourceIndex, $SubgraphIndex, $TombstoneIndex)) {
        throw "REFUSED index deletion of '$Index' ($Why): protected index."
    }
    Write-Step "deleting run index '$Index' ($Why) -- irreversibility, design-lock section 1"
    Invoke-Os -Method DELETE -Path "/$Index" | Out-Null
    $script:DeletedIndices.Add($Index)
}

# ============================================================================================
# PREFLIGHT (all arms). Loud, named checks; nothing is written before these pass.
# ============================================================================================
Write-Step "preflight: arm $Arm rep $Rep against $OpenSearchUrl"

# -- cluster reachable, version, distribution --
try { $rootInfo = Invoke-OsJson -Path '/' }
catch { Fail-Precondition 'cluster-reachable' "cannot reach OpenSearch at $OpenSearchUrl : $_" }
if ($rootInfo.version.distribution -ne 'opensearch' -or $rootInfo.version.number -notlike '2.15.*') {
    Fail-Precondition 'cluster-version' ("expected OpenSearch 2.15.x, the version of the article, " +
        "got $($rootInfo.version.distribution) $($rootInfo.version.number)")
}

# -- cluster health --
$health = Invoke-OsJson -Path '/_cluster/health'
if ($health.status -eq 'red') { Fail-Precondition 'cluster-health' 'cluster health is red' }

# -- ISM plugin present --
$plugins = Invoke-Os -Path '/_cat/plugins'
if ($plugins -notmatch 'opensearch-index-management') {
    Fail-Precondition 'ism-plugin' 'opensearch-index-management plugin not installed; ISM policies cannot run'
}

# -- source index exists with the expected exact document count --
$srcCountRaw = Invoke-OsJson -Path "/$SourceIndex/_count" -AllowNotFound
if ($null -eq $srcCountRaw) { Fail-Precondition 'source-index' "index '$SourceIndex' does not exist" }
$srcCount = [long]$srcCountRaw.count
if ($srcCount -ne $ExpectedDocCount) {
    Fail-Precondition 'source-doc-count' ("index '$SourceIndex' holds $srcCount documents, expected exactly " +
        "$ExpectedDocCount (the generation record). A drifted count invalidates every predicted group count.")
}

# -- source mapping carries every field the operators read (design-lock section 1) --
$mappingRaw = Invoke-Os -Path "/$SourceIndex/_mapping"
$mapping = $mappingRaw | ConvertFrom-Json
$props = $mapping.$SourceIndex.mappings.properties
foreach ($field in @('alertId', 'sensorId', 'sharedSubgraphRef', 'windowStart', 'windowEnd', 'provenance')) {
    if (-not ($props.PSObject.Properties.Name -contains $field)) {
        Fail-Precondition 'source-mapping' "field '$field' missing from live mapping of '$SourceIndex'"
    }
}
$readingProps = $props.provenance.properties.readings.properties
foreach ($field in @('uid', 'value', 'timestamp')) {
    if (-not ($readingProps.PSObject.Properties.Name -contains $field)) {
        Fail-Precondition 'source-mapping' "field 'provenance.readings.$field' missing from live mapping of '$SourceIndex'"
    }
}
# The mapped type of a reading value in the source index, read from the live cluster. It is only recorded
# in the manifest. The comparisons in Test-RungR1 and Test-RungR2 use 32-bit float, the type of the
# minimum and maximum fields in the summary and the aggregate.
$readingValueType = $readingProps.value.type
if ($AttributionField -ne 'subgraph-only') {
    if (-not ($props.PSObject.Properties.Name -contains $AttributionField)) {
        Fail-Precondition 'rule-a-field' ("-AttributionField '$AttributionField' is not in the live mapping " +
            "of '$SourceIndex'. Rule A (design-lock section 0) keeps a field only if it exists; pass " +
            "'subgraph-only' if C0 resolved attribution to the shared subgraph block.")
    }
}

# -- subgraph index exists, has documents, and a sampled reference to a block resolves --
$sgCountRaw = Invoke-OsJson -Path "/$SubgraphIndex/_count" -AllowNotFound
if ($null -eq $sgCountRaw) { Fail-Precondition 'subgraph-index' "index '$SubgraphIndex' does not exist" }
if ([long]$sgCountRaw.count -lt 1) { Fail-Precondition 'subgraph-index' "index '$SubgraphIndex' is empty" }
$sampleDoc = Invoke-OsJson -Method POST -Path "/$SourceIndex/_search" -Body '{"size":1,"_source":["sharedSubgraphRef"]}'
$sampleRef = $sampleDoc.hits.hits[0]._source.sharedSubgraphRef
$refDoc = Invoke-OsJson -Path "/$SubgraphIndex/_doc/$sampleRef" -AllowNotFound
if ($null -eq $refDoc -or -not $refDoc.found) {
    Fail-Precondition 'subgraph-resolvable' ("sampled sharedSubgraphRef '$sampleRef' from '$SourceIndex' " +
        "does not resolve in '$SubgraphIndex' -- a record would lose its link to the metadata block")
}

# -- exact distinct alertId count (R1's predicted output count, design-lock section 1 rung R1) --
$distinctAlerts = Get-CompositeGroupCount -Index $SourceIndex -SourcesJson '[{"alertId":{"terms":{"field":"alertId"}}}]'

# -- exact predicted aggregate group count G (design-lock section 6): distinct
#    (sensorId, sharedSubgraphRef, 1h-bucket(windowStart)) -- same key set as the R2 transform --
$r2SourcesJson = '[{"sensorId":{"terms":{"field":"sensorId"}}},{"sharedSubgraphRef":{"terms":{"field":"sharedSubgraphRef"}}},{"bucketStart":{"date_histogram":{"field":"windowStart","fixed_interval":"1h"}}}]'
$predictedG = Get-CompositeGroupCount -Index $SourceIndex -SourcesJson $r2SourcesJson

# -- codec rule (design-lock section 8): no index.codec override anywhere --
$srcSettings = Invoke-OsJson -Path "/$SourceIndex/_settings"
$srcCodec = $srcSettings.$SourceIndex.settings.index.PSObject.Properties['codec']
if ($null -ne $srcCodec) {
    Fail-Precondition 'codec-rule' ("'$SourceIndex' carries index.codec='$($srcCodec.Value)'; design-lock " +
        "section 8 registers the cluster default codec on every index with no override")
}

# -- ordering rule (design-lock section 3): refuse while any transform job is still running --
$transformList = Invoke-OsJson -Path '/_plugins/_transform?size=100' -AllowNotFound
if ($null -ne $transformList -and [long](Get-Prop $transformList 'total_transforms') -gt 0) {
    foreach ($t in @(Get-Prop $transformList 'transforms')) {
        $inner = Get-Prop $t 'transform'; if ($null -eq $inner) { $inner = $t }
        $tid = Get-Prop $inner 'id'; if (-not $tid) { $tid = Get-Prop $t '_id' }
        if (-not $tid) { continue }
        $exp = Invoke-OsJson -Path "/_plugins/_transform/$tid/_explain" -AllowNotFound
        if ($null -ne $exp) {
            $meta = Get-Prop (Get-Prop $exp "$tid") 'transform_metadata'
            $status = if ($null -ne $meta) { Get-Prop $meta 'status' } else { $null }
            if ($status -in @('init', 'started')) {
                Fail-Precondition 'ordering-rule' ("transform job '$tid' is still $status; one arm's demotion " +
                    "machinery at a time (design-lock section 3)")
            }
        }
    }
}

# -- run-scoped names must be free (never overwrite anything) --
foreach ($idx in @($CloneIndex, $SummaryIndex, $AggregateIndex)) {
    $exists = Invoke-Os -Path "/$idx" -AllowNotFound
    if ($null -ne $exists) {
        Fail-Precondition 'name-collision' "index '$idx' already exists; this run refuses to overwrite it"
    }
}

# -- age thresholds: parse them, check their order, and check that each one fits into the wait
#    budget. The age of the source is only recorded. R1 (and D's delete) attach to the fresh clone, whose creation_date is clone time, so the
#    effective wait for a1 is the full a1 -- bounded below. --
$a1Ms = ConvertTo-Millis $AgeR1; $a2Ms = ConvertTo-Millis $AgeR2; $a3Ms = ConvertTo-Millis $AgeR3
if (-not ($a1Ms -lt $a2Ms -and $a2Ms -lt $a3Ms)) {
    Fail-Precondition 'age-order' "thresholds must satisfy a1 < a2 < a3 (design-lock section 7); got $AgeR1, $AgeR2, $AgeR3"
}
$maxWaitMs = [long]$MaxConditionWaitMinutes * 60000
$srcCreatedMs = Get-IndexCreationDateMs -Index $SourceIndex
$srcAgeMs = [long]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - $srcCreatedMs)
if ($Arm -ne 'K') {
    # The clone starts at age 0; each chained target also starts at age 0 when created. Every rung's
    # threshold must therefore be reachable within the wait budget, or the run can never finish.
    $needed = switch ($Arm) { 'L' { @($a1Ms, $a2Ms, $a3Ms) } 'D' { @($a1Ms) } 'O' { @($a1Ms) } }
    foreach ($ms in $needed) {
        if ($ms -gt $maxWaitMs) {
            Fail-Precondition 'age-unreachable' ("threshold $([TimeSpan]::FromMilliseconds($ms)) can never " +
                "become true on a freshly-created managed index within -MaxConditionWaitMinutes " +
                "$MaxConditionWaitMinutes (a clone's creation_date is clone time). Pass smaller " +
                "thresholds, as the registered shrink rule allows (design-lock section 7), for example " +
                "-AgeR1 10m -AgeR2 20m -AgeR3 30m.")
        }
    }
    # The age of the DATASET is recorded in the manifest (design-lock section 7) but not enforced.
}

# -- docker container inspectable (cost metric needs CPU samples; manifest needs the image) --
$containerImage = $null; $containerImageId = $null
$dockerOk = $true
try {
    $inspect = Invoke-NativeStep -FailureMessage "docker inspect $OpenSearchContainer failed" -Command {
        docker inspect --format '{{.Config.Image}}|{{.Image}}' $OpenSearchContainer
    }
    $parts = ([string]$inspect).Trim().Split('|')
    $containerImage = $parts[0]; $containerImageId = $parts[1]
}
catch {
    $dockerOk = $false
    if ($Arm -ne 'K') {
        Fail-Precondition 'docker-container' ("cannot inspect container '$OpenSearchContainer': $_. The " +
            "demotion-cost metric (design-lock section 4 item 3) requires docker stats sampling; refusing " +
            "to run a demoting arm without it.")
    }
    Write-Warning "docker inspect failed; arm K carries no demotion window, continuing with image=null in the manifest."
}

Write-Step ("preflight OK: N=$srcCount distinctAlerts=$distinctAlerts G=$predictedG srcAge=" +
            [Math]::Round($srcAgeMs / 3600000.0, 2) + "h readingValueType=$readingValueType")

# ============================================================================================
# ISM scheduler settings (design-lock section 1: jobInterval 1 min, jitter 0.0 -- registered).
# The previous settings are saved in cluster-settings-before.json. The new ones stay after the run.
# ============================================================================================
$prevClusterSettings = Invoke-Os -Path '/_cluster/settings?flat_settings=true'
$setResp = Invoke-OsJson -Method PUT -Path '/_cluster/settings' -Body (@'
{"persistent":{"plugins.index_state_management.job_interval":1,"plugins.index_state_management.jitter":0.0}}
'@)
if (-not $setResp.acknowledged) { Fail-Precondition 'ism-settings' 'cluster did not acknowledge ISM job_interval/jitter settings' }
Write-Step 'ISM scheduler set: job_interval=1min, jitter=0.0 (design-lock section 1)'

# ============================================================================================
# Run directory + manifest scaffold (only now that preflight passed).
# ============================================================================================
New-Item -ItemType Directory -Force -Path $RunDir | Out-Null
# Resolve to an absolute path: [System.IO.File] calls resolve relative paths against the PROCESS
# working directory, not the PowerShell location, so a relative -OutDir would scatter files.
$RunDir = (Resolve-Path $RunDir).Path
Write-Step "== Run-Aging-Arm $Arm / rep$Rep -> $RunDir =="
Invoke-Os -Path '/' -SaveTo (Join-Path $RunDir 'cluster-info.json') | Out-Null
Invoke-Os -Path '/_cluster/health' -SaveTo (Join-Path $RunDir 'cluster-health.json') | Out-Null
Invoke-Os -Path '/_cat/indices?v&bytes=b' -SaveTo (Join-Path $RunDir 'cluster-indices-before.txt') | Out-Null
[System.IO.File]::WriteAllText((Join-Path $RunDir 'cluster-settings-before.json'), [string]$prevClusterSettings)
Invoke-Os -Path "/$SourceIndex/_mapping" -SaveTo (Join-Path $RunDir 'source-mapping.json') | Out-Null
Invoke-Os -Path "/$SourceIndex/_settings" -SaveTo (Join-Path $RunDir 'source-settings.json') | Out-Null

$frozenDefaults = @{ AgeR1 = '1d'; AgeR2 = '2d'; AgeR3 = '3d' }
$thresholdsShrunk = ($AgeR1 -ne $frozenDefaults.AgeR1 -or $AgeR2 -ne $frozenDefaults.AgeR2 -or $AgeR3 -ne $frozenDefaults.AgeR3)

$manifest = [ordered]@{
    runId                 = $RunId
    arm                   = $Arm
    rep                   = $Rep
    campaign              = $CampaignSlug
    preregCommit          = $PreregCommit          # the hard gate's output; never optional
    status                = 'incomplete'           # 'completed' only if the whole arm finished; anything else is NOT data
    openSearchUrl         = $OpenSearchUrl
    openSearchVersion     = "$($rootInfo.version.distribution) $($rootInfo.version.number)"
    openSearchContainer   = $OpenSearchContainer
    openSearchImage       = $containerImage
    openSearchImageId     = $containerImageId
    flinkJobJar           = $null                  # no Flink job runs in this harness; aging reads the store only
    clusterHealthAtStart  = $health.status
    sourceIndex           = $SourceIndex
    sourceIndexCreationDateMs = $srcCreatedMs
    sourceIndexAgeMsAtStart   = $srcAgeMs
    subgraphIndex         = $SubgraphIndex
    tombstoneIndex        = $TombstoneIndex
    expectedDocCount      = $ExpectedDocCount
    observedDocCount      = $srcCount
    distinctAlertIdCount  = $distinctAlerts       # R1 predicted output count (design-lock section 1)
    predictedGroupCountG  = $predictedG           # R2 predicted output count (design-lock section 6)
    attributionField      = $AttributionField     # Rule A resolution as supplied (design-lock section 0)
    registerDimension     = $RegisterField        # Rule B resolution as supplied (design-lock section 0)
    readingValueMappedType = $readingValueType    # type in the source index; comparisons use 32-bit float
    ageR1 = $AgeR1; ageR2 = $AgeR2; ageR3 = $AgeR3
    thresholdsShrunk      = $thresholdsShrunk     # true if any threshold differs from frozen 1d/2d/3d (section 7 shrink rule)
    frozenThresholds      = '1d/2d/3d (design-lock section 7)'
    ismJobIntervalMinutes = 1                     # registered, design-lock section 1
    ismJitter             = 0.0
    r3Mechanism           = if ($Arm -eq 'L') { 'scripted-tombstone + ISM policy delete (registered fallback, design-lock section 1 rung R3; no policy action writes the tombstone)' } else { $null }
    cloneIndex            = if ($Arm -in @('L', 'D', 'O')) { $CloneIndex } else { $null }
    summaryIndex          = if ($Arm -in @('L', 'O')) { $SummaryIndex } else { $null }
    aggregateIndex        = if ($Arm -eq 'L') { $AggregateIndex } else { $null }
    policies              = @()
    createdIndices        = @()
    deletedIndices        = @()
    sampleAlertIds        = @()                   # section 5 sample-selection rule, resolved below
    sampleSensorIds       = @()
    sampleSubgraphRefs    = @()
    timeRangeT1           = $null                 # full dataset span (section 5 time-range rule)
    timeRangeT2           = $null
    disclosedBounds       = @(
        "MaxConditionWaitMinutes=$MaxConditionWaitMinutes (operational patience bound per rung; exceeding it FAILS the run, nothing is truncated)",
        "SettleSeconds=$SettleSeconds between _forcemerge and each storage reading (value taken from an earlier feasibility test); two complete cycles of [retention-lease wait, forcemerge, refresh, settle, read, store==live-segment check], one reading each (C3 spread)",
        'composite-aggregation pagination page size 1000 (exact counts, no sampling)',
        'Q4 per-meter list captured at page size 10000; the run fails loudly if a meter owns more (never truncated silently)',
        'ISM history granularity 1 min (design-lock section 4 item 4, disclosed)'
    )
    startedAtUtc          = $null
    endedAtUtc            = $null
    rungWindows           = [ordered]@{}          # per-rung UTC start/end of the demotion window (CPU attribution)
    repoCommit            = (git -C $RepoRoot rev-parse HEAD 2>$null)
    failure               = $null
}

function Save-Manifest {
    $manifest.policies = @($script:CreatedPolicies)
    $manifest.createdIndices = @($script:CreatedIndices)
    $manifest.deletedIndices = @($script:DeletedIndices)
    ($manifest | ConvertTo-Json -Depth 10) | Set-Content -Path (Join-Path $RunDir 'manifest.json') -Encoding utf8
}

# ============================================================================================
# Measurement functions (design-lock section 4)
# ============================================================================================

# Storage per tier: _forcemerge max_num_segments=1, settle, _cat/indices?bytes=b -- identical on
# every tier and every arm (section 4 item 1). Read twice so residual settle drift is visible.
function Measure-TierStorage {
    param([Parameter(Mandatory)][string]$Index, [Parameter(Mandatory)][string]$Label)
    Write-Step "storage measurement '$Label' on $Index (two forcemerge + settle ${SettleSeconds}s cycles, one reading each)"
    # Two complete forcemerge -> settle -> read cycles, not one forcemerge with two reads: calibration
    # C3 (design-lock section 9) defines the measurement spread as the difference "across 2 repeat
    # force-merge/settle cycles", so every storage file carries that spread directly. One forcemerge
    # with two readings would show the settle drift only.
    $out = Join-Path $RunDir "storage-$Label.txt"
    $lines = New-Object System.Collections.Generic.List[string]
    foreach ($reading in 1, 2) {
        # (a) Wait until every operation is outside soft-delete recovery-source retention. OpenSearch
        #     keeps a second copy of _source (_recovery_source) for operations still covered by the
        #     shard's peer-recovery retention lease; a force-merge prunes it only for operations
        #     below the lease's retaining_seq_no, and the lease is renewed on a ~30 s cadence. A
        #     merge run seconds after the last write therefore produces a single segment that still
        #     carries the retained copy. Two calibration runs without this wait show the effect on the
        #     aggregate tier (written by the R2 transform and rewritten by the bucketEnd
        #     update_by_query moments before): cycle 1 read 1,836,167 and 1,832,655 B, cycle 2 read
        #     1,021,048 and 1,020,939 B. So: wait for the lease.
        $leaseDeadline = (Get-Date).AddMinutes(10)
        while ($true) {
            $shardStats = (Invoke-Os -Path "/$Index/_stats?level=shards" | ConvertFrom-Json).indices.$Index.shards.'0'[0]
            $maxSeq = [long]$shardStats.seq_no.max_seq_no
            $minRetaining = ($shardStats.retention_leases.leases | ForEach-Object { [long]$_.retaining_seq_no } | Measure-Object -Minimum).Minimum
            if ($null -eq $minRetaining -or $minRetaining -gt $maxSeq) { break }
            if ((Get-Date) -gt $leaseDeadline) { throw "MEASUREMENT FAILED [$Label]: $Index retention lease still retains seq_no $minRetaining <= max_seq_no $maxSeq 10 min after the last write (cycle $reading)" }
            Start-Sleep -Seconds 5
        }
        # (b) Force-merge to one segment; (c) wait until the reader shows one segment.
        Invoke-Os -Method POST -Path "/$Index/_forcemerge?max_num_segments=1" | Out-Null
        $deadline = (Get-Date).AddMinutes(10)
        while ($true) {
            $segs = Invoke-Os -Path "/_cat/segments/$Index`?h=segment"
            $segCount = @($segs -split "`n" | Where-Object { $_.Trim() }).Count
            if ($segCount -le 1) { break }
            if ((Get-Date) -gt $deadline) { throw "MEASUREMENT FAILED [$Label]: $Index still has $segCount segments 10 min after forcemerge (cycle $reading)" }
            Start-Sleep -Seconds 5
        }
        # (d) Refresh, so the previous reader releases the merged-away files; (e) settle, which also
        #     outlasts index.store.stats_refresh_interval (10 s: _cat store sizes are cached that long).
        Invoke-Os -Method POST -Path "/$Index/_refresh" | Out-Null
        Start-Sleep -Seconds $SettleSeconds
        # (f) Read; (g) the reading must equal the live segment plus the commit file, or fail loudly.
        $cat = Invoke-Os -Path "/_cat/indices/$Index`?h=index,docs.count,pri.store.size&bytes=b"
        $storeBytes = [long](($cat.Trim() -split '\s+')[-1])
        $segBytes = [long]((Invoke-Os -Path "/_cat/segments/$Index`?h=size&bytes=b").Trim())
        if ([Math]::Abs($storeBytes - $segBytes) -gt 4096) { throw "MEASUREMENT FAILED [$Label]: $Index store $storeBytes B vs live segment $segBytes B (cycle $reading): the store still holds files outside the single live segment" }
        $lines.Add("reading ${reading}: $($cat.Trim())")
    }
    $lines.Add((Invoke-Os -Path "/_cat/segments/$Index`?v"))
    $settingsRaw = Invoke-Os -Path "/$Index/_settings"
    $codec = ($settingsRaw | ConvertFrom-Json).$Index.settings.index.PSObject.Properties['codec']
    $lines.Add("index.codec: " + $(if ($codec) { $codec.Value } else { '(cluster default -- no override, design-lock section 8)' }))
    [System.IO.File]::WriteAllLines($out, $lines)
    Write-Step "storage '$Label': $($lines[0])"
}

# CPU of the OpenSearch container during a transition: docker stats, with a pause of 5 s between two
# samples (section 4 item 3). Background job.
function Start-CpuSampling {
    param([Parameter(Mandatory)][string]$CsvPath)
    'unixMs,cpuPerc,memUsage' | Set-Content -Path $CsvPath -Encoding utf8
    return Start-Job -ScriptBlock {
        param($container, $csv)
        while ($true) {
            $s = docker stats $container --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' 2>$null
            if ($LASTEXITCODE -eq 0 -and $s) {
                "$([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()),$s" | Add-Content -Path $csv -Encoding utf8
            }
            Start-Sleep -Seconds 5
        }
    } -ArgumentList $OpenSearchContainer, $CsvPath
}
function Stop-CpuSampling {
    param($Job)
    if ($Job) { Stop-Job $Job -ErrorAction SilentlyContinue; Remove-Job $Job -Force -ErrorAction SilentlyContinue }
}

# ISM evidence capture: explain + history + transform state.
function Save-IsmEvidence {
    param([Parameter(Mandatory)][string]$Index, [Parameter(Mandatory)][string]$Label)
    Invoke-Os -Path "/_plugins/_ism/explain/$Index" -SaveTo (Join-Path $RunDir "ism-explain-$Label.json") -AllowNotFound | Out-Null
    # unmapped_type + ignore_unavailable: the history indices are created lazily by the ISM plugin
    # and their mapping is not ours to rely on; without these a sort on a not-yet-mapped
    # history_timestamp returns HTTP 400.
    $histBody = "{""size"":200,""query"":{""bool"":{""should"":[{""term"":{""managed_index_meta_data.index"":""$Index""}},{""term"":{""managed_index_meta_data.index.raw"":""$Index""}}]}},""sort"":[{""history_timestamp"":{""order"":""asc"",""unmapped_type"":""long""}}]}"
    Invoke-Os -Method POST -Path '/.opendistro-ism-managed-index-history-*/_search?ignore_unavailable=true' -Body $histBody `
        -SaveTo (Join-Path $RunDir "ism-history-$Label.json") -AllowNotFound | Out-Null
    Invoke-Os -Path '/_plugins/_transform?size=100' -SaveTo (Join-Path $RunDir "transform-jobs-$Label.json") -AllowNotFound | Out-Null
}

# Statistics of the transform for the cost metric: index time and search time from _explain, and the
# documents processed and indexed (section 4 item 3). OpenSearch reports no start and end time of one
# execution (docs/preregistration.md, section 9, item 2).
function Save-TransformExplains {
    param([Parameter(Mandatory)][string]$TargetIndex, [Parameter(Mandatory)][string]$Label)
    $list = Invoke-OsJson -Path '/_plugins/_transform?size=100' -AllowNotFound
    if ($null -eq $list) { return }
    foreach ($t in @(Get-Prop $list 'transforms')) {
        $inner = Get-Prop $t 'transform'; if ($null -eq $inner) { $inner = $t }
        if ((Get-Prop $inner 'target_index') -eq $TargetIndex) {
            $tidVal = Get-Prop $inner 'id'; if (-not $tidVal) { $tidVal = Get-Prop $t '_id' }
            if (-not $tidVal) { continue }
            Invoke-Os -Path "/_plugins/_transform/$tidVal/_explain" `
                -SaveTo (Join-Path $RunDir "transform-explain-$Label-$tidVal.json") -AllowNotFound | Out-Null
        }
    }
}

# After a transform rung's doc-count condition holds, wait until no transform job on the cluster
# is still init/started, so _explain stats and the storage measurement see a finished job.
function Wait-TransformsIdle {
    param([string]$Label)
    $deadline = (Get-Date).AddMinutes(5)
    while ($true) {
        $busy = $false
        $list = Invoke-OsJson -Path '/_plugins/_transform?size=100' -AllowNotFound
        if ($null -ne $list) {
            foreach ($t in @(Get-Prop $list 'transforms')) {
                $inner = Get-Prop $t 'transform'; if ($null -eq $inner) { $inner = $t }
                $tid = Get-Prop $inner 'id'; if (-not $tid) { $tid = Get-Prop $t '_id' }
                if (-not $tid) { continue }
                $exp = Invoke-OsJson -Path "/_plugins/_transform/$tid/_explain" -AllowNotFound
                if ($null -ne $exp) {
                    $meta = Get-Prop (Get-Prop $exp "$tid") 'transform_metadata'
                    $status = if ($null -ne $meta) { Get-Prop $meta 'status' } else { $null }
                    if ($status -in @('init', 'started')) { $busy = $true }
                }
            }
        }
        if (-not $busy) { return }
        if ((Get-Date) -gt $deadline) { throw "TRANSFORM STILL RUNNING [$Label]: a transform job stayed init/started 5 min after its target reached the predicted count" }
        Start-Sleep -Seconds 5
    }
}

# ============================================================================================
# Section-5 fixed query set. Sample-selection rule and time-range rule are registered verbatim;
# section 5 fixes what each query asks, and the query bodies below are written for this script. The
# manifest records the commit of the script. Answers are captured RAW per tier; per-rung pass adjudication is in Test-Rung* below.
# ============================================================================================
function Resolve-QuerySamples {
    # Alert-keyed: first 3 alertId ascending. Meter-keyed: distinct sensorIds owning them,
    # ascending, capped at 3 (fewer disclosed). Metadata blocks: their sharedSubgraphRefs.
    $r = Invoke-OsJson -Method POST -Path "/$SourceIndex/_search" `
        -Body '{"size":3,"sort":[{"alertId":"asc"}],"_source":["alertId","sensorId","sharedSubgraphRef"]}'
    $alerts = @(); $sensors = @(); $refs = @()
    foreach ($h in $r.hits.hits) {
        $alerts += $h._source.alertId
        if ($sensors -notcontains $h._source.sensorId) { $sensors += $h._source.sensorId }
        if ($refs -notcontains $h._source.sharedSubgraphRef) { $refs += $h._source.sharedSubgraphRef }
    }
    if ($alerts.Count -lt 3) {
        throw "QUERY SAMPLE FAILED: only $($alerts.Count) alerts in '$SourceIndex'; the section-5 rule needs 3."
    }
    $sensors = @($sensors | Sort-Object | Select-Object -First 3)
    if ($sensors.Count -lt 3) { Write-Step "sample meters: only $($sensors.Count) distinct (disclosed per section 5)" }
    $span = Invoke-OsJson -Method POST -Path "/$SourceIndex/_search" `
        -Body '{"size":0,"aggs":{"t1":{"min":{"field":"windowStart"}},"t2":{"max":{"field":"windowEnd"}}}}'
    # @() forced: a single-element result collapses to a scalar, and StrictMode makes .Count
    # throw on a scalar.
    $manifest.sampleAlertIds = @($alerts)
    $manifest.sampleSensorIds = @($sensors)
    $manifest.sampleSubgraphRefs = @($refs)
    $manifest.timeRangeT1 = [long]$span.aggregations.t1.value
    $manifest.timeRangeT2 = [long]$span.aggregations.t2.value
    Write-Step "samples: alerts=$($alerts -join ',') meters=$($sensors -join ',') span=[$($manifest.timeRangeT1),$($manifest.timeRangeT2)]"
}

# Run the whole query set against one tier; save every response verbatim. $Tier names which rung's
# schema the index holds: detailed | summary | aggregate. Queries that a state can no longer
# answer (section 5) are STILL run -- their empty responses show that no answer is given.
function Invoke-QuerySet {
    param([Parameter(Mandatory)][string]$Index, [Parameter(Mandatory)][string]$Tier, [Parameter(Mandatory)][string]$Label)
    $t1 = $manifest.timeRangeT1; $t2 = $manifest.timeRangeT2
    # Time filter per tier (section 5 time-range rule, [t1,t2] = the full dataset span). DETAILED and
    # SUMMARY documents carry a per-alert windowStart, so "in [t1,t2]" is windowStart in range. An
    # AGGREGATE document carries only the 1-hour bucket envelope [bucketStart, bucketEnd) -- the
    # registered coarsening of Q3/Q4 ("bucket envelope only") -- so the only honest realisation is
    # "the bucket OVERLAPS [t1,t2]": bucketStart <= t2 AND bucketEnd > t1. The simpler condition
    # "bucketStart in [t1,t2]" would exclude the bucket that contains t1, unless t1 falls on an exact
    # hour. On a dataset generated inside one hour bucket it would exclude every aggregate document.
    # bucketEnd is filled before any aggregate-tier query runs (see the R2 block).
    $timeField = if ($Tier -eq 'aggregate') { 'bucketStart' } else { 'windowStart' }
    $timeFilter = if ($Tier -eq 'aggregate') {
        "{""range"":{""bucketStart"":{""lte"":$t2}}},{""range"":{""bucketEnd"":{""gt"":$t1}}}"
    } else {
        "{""range"":{""windowStart"":{""gte"":$t1,""lte"":$t2}}}"
    }
    $i = 0
    foreach ($alert in $manifest.sampleAlertIds) {
        $i++
        # Q1 reachability; Q2 attribution; Q3 temporal scope (alert-keyed; per-alert refusal expected at aggregate)
        $src = switch ($Tier) {
            'detailed' { '"_source":["alertId","sensorId","sharedSubgraphRef","windowStart","windowEnd","provenance.readings","tupleCount"]' }
            default    { '"_source":true' }
        }
        Invoke-Os -Method POST -Path "/$Index/_search" `
            -Body "{""query"":{""term"":{""alertId"":""$alert""}},$src}" `
            -SaveTo (Join-Path $RunDir "q123-alert$i-$Label.json") | Out-Null
    }
    # Q2 step 2: subgraph resolution from this tier's answers (sampled refs)
    $j = 0
    foreach ($ref in $manifest.sampleSubgraphRefs) {
        $j++
        Invoke-Os -Path "/$SubgraphIndex/_doc/$ref" -SaveTo (Join-Path $RunDir "q2-subgraph$j-$Label.json") -AllowNotFound | Out-Null
    }
    # Q4 meter history in [t1,t2]. Page size 10000 (the index max_result_window default); if a
    # meter owns more, the run FAILS loudly rather than silently truncating the per-alert list.
    $k = 0
    foreach ($sensor in $manifest.sampleSensorIds) {
        $k++
        $q4raw = Invoke-Os -Method POST -Path "/$Index/_search" `
            -Body "{""size"":10000,""track_total_hits"":true,""query"":{""bool"":{""filter"":[{""term"":{""sensorId"":""$sensor""}},$timeFilter]}},""sort"":[{""$timeField"":""asc""}]}" `
            -SaveTo (Join-Path $RunDir "q4-meter$k-$Label.json")
        $q4 = $q4raw | ConvertFrom-Json
        $q4Total = [long]$q4.hits.total.value
        if ($q4Total -gt @($q4.hits.hits).Count) {
            throw "QUERY CAPTURE FAILED [Q4/$Label]: meter '$sensor' owns $q4Total documents in range, page holds only $(@($q4.hits.hits).Count) -- refusing to truncate silently"
        }
    }
    # Q5 inverse attribution: meters referencing subgraph block, in range (through the reference to the block)
    $j = 0
    foreach ($ref in $manifest.sampleSubgraphRefs) {
        $j++
        Invoke-Os -Method POST -Path "/$Index/_search" `
            -Body "{""size"":0,""query"":{""bool"":{""filter"":[{""term"":{""sharedSubgraphRef"":""$ref""}},$timeFilter]}},""aggs"":{""meters"":{""composite"":{""size"":1000,""sources"":[{""sensorId"":{""terms"":{""field"":""sensorId""}}}]}}}}" `
            -SaveTo (Join-Path $RunDir "q5-subgraph$j-$Label.json") | Out-Null
    }
    # Q6 existence for [t1,t2]
    Invoke-Os -Method POST -Path "/$Index/_count" `
        -Body "{""query"":{""bool"":{""filter"":[$timeFilter]}}}" `
        -SaveTo (Join-Path $RunDir "q6-$Label.json") | Out-Null
}

# ============================================================================================
# Per-rung verification (design-lock section 1, irreversibility: BOTH (i) predicted count and
# (ii) the query pass rule must hold before R1 or R2 deletes its source index). In R3 the policy
# deletes the aggregate first; the checks that the index is gone and the tombstone exists follow.
# Reading values: both sides are cast to 32-bit float, the type of the minimum and maximum in the
# summary and the aggregate, then compared for exact equality. The plan fixed double, see
# docs/preregistration.md, section 9, item 1.
# ============================================================================================
function Get-QueryDoc {
    # Reads back a query artefact saved by Invoke-QuerySet. The writer names files "<name>.json";
    # callers pass the bare name, the extension is appended here.
    param([string]$File)
    $p = Join-Path $RunDir "$File.json"
    if (-not (Test-Path $p)) { throw "VERIFICATION INPUT MISSING: expected query artefact '$p' was never written; refusing to verify without it." }
    (Get-Content $p -Raw) | ConvertFrom-Json
}

function Test-RungR1 {
    param([Parameter(Mandatory)][string]$BaselineLabel, [Parameter(Mandatory)][string]$SummaryLabel)
    $fails = New-Object System.Collections.Generic.List[string]
    # (i) doc count == distinct alertId count of the source (section 1 rung R1)
    $cnt = Get-IndexDocCount -Index $SummaryIndex
    if ($cnt -ne $manifest.distinctAlertIdCount) {
        $fails.Add("R1 count: summary holds $cnt docs, predicted $($manifest.distinctAlertIdCount) (distinct alertId)")
    }
    # (ii) Q1-Q3 per sample alert, summary vs detailed baseline
    for ($i = 1; $i -le 3; $i++) {
        $d = (Get-QueryDoc "q123-alert$i-$BaselineLabel").hits.hits
        $s = (Get-QueryDoc "q123-alert$i-$SummaryLabel").hits.hits
        if (-not $d -or -not $s) { $fails.Add("Q1-3 alert${i}: empty result (detailed=$([bool]$d) summary=$([bool]$s))"); continue }
        $ds = $d[0]._source; $ss = $s[0]._source
        $readings = @($ds.provenance.readings)
        if ([long]$ss.readingCount -ne $readings.Count) { $fails.Add("Q1 alert${i}: readingCount $($ss.readingCount) != $($readings.Count)") }
        # Reading values: cast to 32-bit float, see the note above
        $vmin = ($readings | Measure-Object -Property value -Minimum).Minimum
        $vmax = ($readings | Measure-Object -Property value -Maximum).Maximum
        if ([float]$ss.minReadingValue -ne [float]$vmin) { $fails.Add("Q1 alert${i}: minReadingValue $($ss.minReadingValue) != cast($vmin)") }
        if ([float]$ss.maxReadingValue -ne [float]$vmax) { $fails.Add("Q1 alert${i}: maxReadingValue $($ss.maxReadingValue) != cast($vmax)") }
        # Timestamps are whole epoch milliseconds, compared exactly
        $tmin = ($readings | Measure-Object -Property timestamp -Minimum).Minimum
        $tmax = ($readings | Measure-Object -Property timestamp -Maximum).Maximum
        if ([long]$ss.minReadingTimestamp -ne [long]$tmin) { $fails.Add("Q1 alert${i}: minReadingTimestamp $($ss.minReadingTimestamp) != $tmin") }
        if ([long]$ss.maxReadingTimestamp -ne [long]$tmax) { $fails.Add("Q1 alert${i}: maxReadingTimestamp $($ss.maxReadingTimestamp) != $tmax") }
        foreach ($f in @('sensorId', 'sharedSubgraphRef')) {
            if ($ds.$f -ne $ss.$f) { $fails.Add("Q2 alert${i}: $f mismatch '$($ds.$f)' vs '$($ss.$f)'") }
        }
        foreach ($f in @('windowStart', 'windowEnd')) {
            if ([long]$ds.$f -ne [long]$ss.$f) { $fails.Add("Q3 alert${i}: $f $($ds.$f) != $($ss.$f)") }
        }
    }
    # Q5: the set of meters of each metadata block is the same in both states
    for ($j = 1; $j -le @($manifest.sampleSubgraphRefs).Count; $j++) {
        $db = @((Get-QueryDoc "q5-subgraph$j-$BaselineLabel").aggregations.meters.buckets | ForEach-Object { $_.key.sensorId }) -join ','
        $sb = @((Get-QueryDoc "q5-subgraph$j-$SummaryLabel").aggregations.meters.buckets | ForEach-Object { $_.key.sensorId }) -join ','
        if ($db -ne $sb) { $fails.Add("Q5 subgraph${j}: meter set '$sb' != baseline '$db'") }
    }
    return $fails
}

function Test-RungR2 {
    param([Parameter(Mandatory)][string]$SummaryLabel, [Parameter(Mandatory)][string]$AggregateLabel)
    $fails = New-Object System.Collections.Generic.List[string]
    # (i) doc count == the independently pre-computed group count G (sections 1, 6; C1 go-criterion)
    $cnt = Get-IndexDocCount -Index $AggregateIndex
    if ($cnt -ne $manifest.predictedGroupCountG) {
        $fails.Add("R2 count: aggregate holds $cnt docs, predicted G=$($manifest.predictedGroupCountG)")
    }
    # Q1-Q3 must be the documented refusal at AGGREGATE (empty per-alert answer), never a wrong answer
    for ($i = 1; $i -le 3; $i++) {
        $a = (Get-QueryDoc "q123-alert$i-$AggregateLabel").hits.hits
        if ($a) { $fails.Add("Q1-3 alert${i}: aggregate tier returned a per-alert answer; the registered path is a documented refusal (section 5)") }
    }
    # Q4: per-meter alert count -- sum(alertCount) over buckets == the summary tier's per-alert list length
    for ($k = 1; $k -le @($manifest.sampleSensorIds).Count; $k++) {
        $sHits = @((Get-QueryDoc "q4-meter$k-$SummaryLabel").hits.hits)
        $aHits = @((Get-QueryDoc "q4-meter$k-$AggregateLabel").hits.hits)
        $sumAlerts = 0; foreach ($h in $aHits) { $sumAlerts += [long]$h._source.alertCount }
        if ($sumAlerts -ne $sHits.Count) { $fails.Add("Q4 meter${k}: sum(alertCount)=$sumAlerts != summary per-alert list $($sHits.Count)") }
        # value envelope: aggregate min<=summary min, aggregate max>=summary max would be containment;
        # the operator registers min-of-mins/max-of-maxes over the SAME group, so equality over the
        # meter's whole range: compare envelopes.
        if ($sHits.Count -gt 0 -and $aHits.Count -gt 0) {
            $sMin = ($sHits | ForEach-Object { [float]$_._source.minReadingValue } | Measure-Object -Minimum).Minimum
            $sMax = ($sHits | ForEach-Object { [float]$_._source.maxReadingValue } | Measure-Object -Maximum).Maximum
            $aMin = ($aHits | ForEach-Object { [float]$_._source.minReadingValue } | Measure-Object -Minimum).Minimum
            $aMax = ($aHits | ForEach-Object { [float]$_._source.maxReadingValue } | Measure-Object -Maximum).Maximum
            if ([float]$aMin -ne [float]$sMin -or [float]$aMax -ne [float]$sMax) {
                $fails.Add("Q4 meter${k}: value envelope [$aMin,$aMax] != summary [$sMin,$sMax]")
            }
        }
    }
    # Q5: the set of meters is unchanged in the aggregate (exact set, section 5)
    for ($j = 1; $j -le @($manifest.sampleSubgraphRefs).Count; $j++) {
        $sb = @((Get-QueryDoc "q5-subgraph$j-$SummaryLabel").aggregations.meters.buckets | ForEach-Object { $_.key.sensorId }) -join ','
        $ab = @((Get-QueryDoc "q5-subgraph$j-$AggregateLabel").aggregations.meters.buckets | ForEach-Object { $_.key.sensorId }) -join ','
        if ($sb -ne $ab) { $fails.Add("Q5 subgraph${j}: meter set '$ab' != summary '$sb'") }
    }
    # Q6 still answers yes
    $q6 = Get-QueryDoc "q6-$AggregateLabel"
    if ([long]$q6.count -lt 1) { $fails.Add('Q6: aggregate tier reports zero documents in the dataset span') }
    return $fails
}

function Assert-RungPassed {
    # $Fails deliberately NOT Mandatory: PowerShell rejects an empty collection on a Mandatory
    # parameter, and an empty fail list is exactly the PASS path.
    param([Parameter(Mandatory)][string]$Rung, $Fails, [Parameter(Mandatory)][string]$VerdictFile)
    # Returning a List[string] unrolls onto the pipeline, so a zero-fail rung arrives here as $null
    # and a one-fail rung as a bare string. StrictMode makes .Count throw on both, and @($null) is
    # a ONE-element array holding $null -- so a plain @() wrap would turn a clean rung into a false
    # failure. Filter the nulls and empties, then count.
    $failList = @($Fails | Where-Object { $null -ne $_ -and "$_".Trim() -ne '' })
    $verdict = if ($failList.Count -eq 0) { 'PASS' } else { 'FAIL' }
    $lines = @("$Rung per-rung verification: $verdict") + $failList
    [System.IO.File]::WriteAllLines((Join-Path $RunDir $VerdictFile), $lines)
    Write-Step "$Rung verification: $verdict"
    if ($failList.Count -gt 0) {
        throw "RUNG VERIFICATION FAILED [$Rung]: $($failList.Count) check(s) failed -- see $VerdictFile. " +
              "After R1 or R2 the source index is NOT deleted (design-lock section 1); in R3 the policy " +
              "has already deleted it. This arm FAILS (H2 falsifier territory); adjudication belongs " +
              "to the analysis, but the run stops here rather than continue past a break."
    }
}

# ============================================================================================
# Building blocks: clone, ISM policy attach + wait
# ============================================================================================
function New-CloneOfSource {
    Write-Step "cloning $SourceIndex -> $CloneIndex (design-lock section 3 clone procedure)"
    Invoke-OsJson -Method PUT -Path "/$SourceIndex/_settings" -Body '{"index.blocks.write":true}' | Out-Null
    try {
        Invoke-OsJson -Method POST -Path "/$SourceIndex/_clone/$CloneIndex" `
            -Body '{"settings":{"index.number_of_replicas":0}}' | Out-Null
    }
    finally {
        # restore writability of the pristine original no matter what
        Invoke-OsJson -Method PUT -Path "/$SourceIndex/_settings" -Body '{"index.blocks.write":false}' | Out-Null
    }
    $script:CreatedIndices.Add($CloneIndex)
    Invoke-Os -Path "/_cluster/health/$CloneIndex`?wait_for_status=yellow&timeout=120s" | Out-Null
    Invoke-OsJson -Method PUT -Path "/$CloneIndex/_settings" -Body '{"index.blocks.write":false}' | Out-Null
    $deadline = (Get-Date).AddMinutes(5)
    while ((Get-IndexDocCount -Index $CloneIndex) -ne $manifest.observedDocCount) {
        if ((Get-Date) -gt $deadline) { throw "CLONE FAILED: $CloneIndex doc count never reached $($manifest.observedDocCount)" }
        Start-Sleep -Seconds 2
    }
    $cloneCreated = Get-IndexCreationDateMs -Index $CloneIndex
    $manifest.rungWindows['cloneCreatedAtMs'] = $cloneCreated
    Write-Step "clone ready: $CloneIndex ($($manifest.observedDocCount) docs; creation_date=$cloneCreated -- clone time, see AGES in the header)"
}

function New-IsmPolicy {
    param([Parameter(Mandatory)][string]$PolicyId, [Parameter(Mandatory)][string]$PolicyJson)
    $existing = Invoke-Os -Path "/_plugins/_ism/policies/$PolicyId" -AllowNotFound
    if ($null -ne $existing) { throw "POLICY COLLISION: ISM policy '$PolicyId' already exists; refusing to overwrite." }
    Invoke-OsJson -Method PUT -Path "/_plugins/_ism/policies/$PolicyId" -Body $PolicyJson | Out-Null
    $script:CreatedPolicies.Add($PolicyId)
    [System.IO.File]::WriteAllText((Join-Path $RunDir "policy-$PolicyId.json"), $PolicyJson)
    # read-back: the policy must be present before anything is attached to it
    $back = Invoke-Os -Path "/_plugins/_ism/policies/$PolicyId" -AllowNotFound
    if ($null -eq $back) { throw "POLICY MISSING after PUT: '$PolicyId' did not persist." }
}

# Attach a policy to an index and wait until the terminal condition holds. The age condition must
# be genuinely true already, or become true within the wait budget -- never faked (section 7).
function Invoke-PolicyRung {
    param(
        [Parameter(Mandatory)][string]$Index,
        [Parameter(Mandatory)][string]$PolicyId,
        [Parameter(Mandatory)][long]$AgeMs,
        [Parameter(Mandatory)][string]$RungLabel,
        [Parameter(Mandatory)][scriptblock]$IsDone   # -> $true when the rung's effect is observable
    )
    $created = Get-IndexCreationDateMs -Index $Index
    $ageNow = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() - $created
    $waitForAge = $AgeMs - $ageNow
    if ($waitForAge -gt ($MaxConditionWaitMinutes * 60000)) {
        throw "AGE CONDITION UNREACHABLE [$RungLabel]: '$Index' is $([Math]::Round($ageNow/60000.0,1)) min old; " +
              "threshold $([Math]::Round($AgeMs/60000.0,1)) min cannot become true within -MaxConditionWaitMinutes " +
              "$MaxConditionWaitMinutes. Shrink the threshold to a value the real age satisfies (design-lock " +
              "section 7 shrink rule) -- never fake a clock."
    }
    $cpuCsv = Join-Path $RunDir "cpu-samples-$RungLabel.csv"
    $cpuJob = Start-CpuSampling -CsvPath $cpuCsv
    $manifest.rungWindows["$RungLabel-startUtc"] = (Get-Date).ToUniversalTime().ToString('o')
    try {
        Write-Step "attaching policy '$PolicyId' to '$Index' (age now $([Math]::Round($ageNow/60000.0,1)) min, threshold $([Math]::Round($AgeMs/60000.0,1)) min)"
        Invoke-OsJson -Method POST -Path "/_plugins/_ism/add/$Index" -Body "{""policy_id"":""$PolicyId""}" | Out-Null
        $deadline = (Get-Date).AddMinutes($MaxConditionWaitMinutes)
        while ($true) {
            if (& $IsDone) { break }
            if ((Get-Date) -gt $deadline) {
                Save-IsmEvidence -Index $Index -Label "$RungLabel-timeout"
                throw "RUNG TIMEOUT [$RungLabel]: policy '$PolicyId' on '$Index' did not complete within " +
                      "$MaxConditionWaitMinutes min. ISM evidence saved with suffix '$RungLabel-timeout'. " +
                      "The run FAILS; nothing was truncated."
            }
            Start-Sleep -Seconds 15
        }
    }
    finally {
        $manifest.rungWindows["$RungLabel-endUtc"] = (Get-Date).ToUniversalTime().ToString('o')
        Stop-CpuSampling -Job $cpuJob
    }
    Write-Step "rung '$RungLabel' complete"
}

# ============================================================================================
# Operator definitions (design-lock section 1). R1 collapses the readings of one alert into one
# summary document. Rule A's attribution field joins the group key when it is a field of the alert
# document. R2 collapses the summaries of one meter, metadata block and 1-hour UTC bucket into one
# aggregate document.
# ============================================================================================
$attrGroupJson = ''
$attrMappingJson = ''
if ($AttributionField -ne 'subgraph-only') {
    $attrGroupJson = ",{""terms"":{""source_field"":""$AttributionField"",""target_field"":""$AttributionField""}}"
    # Rule A field mapped keyword on the target; its live mapped type is a C0/parameter-lock record.
    $attrMappingJson = ",""$AttributionField"":{""type"":""keyword""}"
}

function Get-R1PolicyJson {
    param([Parameter(Mandatory)][string]$Age)
    @"
{
  "policy": {
    "policy_id": "$PolicyR1",
    "description": "staged-provenance-reduction rung R1 (DETAILED -> SUMMARY, one summary per alert; design-lock section 1). Run $RunId.",
    "default_state": "full-detail",
    "states": [
      {
        "name": "full-detail",
        "actions": [],
        "transitions": [ { "state_name": "summary", "conditions": { "min_index_age": "$Age" } } ]
      },
      {
        "name": "summary",
        "actions": [
          {
            "transform": {
              "ism_transform": {
                "description": "One summary document per alertId; the readings become a count, a value range and a time range; sharedSubgraphRef is preserved.",
                "target_index": "$SummaryIndex",
                "page_size": 1000,
                "data_selection_query": { "match_all": {} },
                "groups": [
                  { "terms": { "source_field": "alertId", "target_field": "alertId" } },
                  { "terms": { "source_field": "sensorId", "target_field": "sensorId" } },
                  { "terms": { "source_field": "sharedSubgraphRef", "target_field": "sharedSubgraphRef" } }$attrGroupJson
                ],
                "aggregations": {
                  "readingCount": { "value_count": { "field": "provenance.readings.uid" } },
                  "minReadingTimestamp": { "min": { "field": "provenance.readings.timestamp" } },
                  "maxReadingTimestamp": { "max": { "field": "provenance.readings.timestamp" } },
                  "minReadingValue": { "min": { "field": "provenance.readings.value" } },
                  "maxReadingValue": { "max": { "field": "provenance.readings.value" } },
                  "windowStart": { "min": { "field": "windowStart" } },
                  "windowEnd": { "max": { "field": "windowEnd" } }
                }
              }
            }
          }
        ],
        "transitions": []
      }
    ]
  }
}
"@
}

function Get-R2PolicyJson {
    param([Parameter(Mandatory)][string]$Age)
    @"
{
  "policy": {
    "policy_id": "$PolicyR2",
    "description": "staged-provenance-reduction rung R2 (SUMMARY -> AGGREGATE, one aggregate per meter, metadata block and hour; design-lock section 1). Run $RunId.",
    "default_state": "summary-hold",
    "states": [
      {
        "name": "summary-hold",
        "actions": [],
        "transitions": [ { "state_name": "aggregate", "conditions": { "min_index_age": "$Age" } } ]
      },
      {
        "name": "aggregate",
        "actions": [
          {
            "transform": {
              "ism_transform": {
                "description": "Meter-period collapse: group (sensorId, sharedSubgraphRef, 1h UTC bucket of windowStart); alertId dropped, no ID array.",
                "target_index": "$AggregateIndex",
                "page_size": 1000,
                "data_selection_query": { "match_all": {} },
                "groups": [
                  { "terms": { "source_field": "sensorId", "target_field": "sensorId" } },
                  { "terms": { "source_field": "sharedSubgraphRef", "target_field": "sharedSubgraphRef" } }$attrGroupJson,
                  { "date_histogram": { "source_field": "windowStart", "target_field": "bucketStart", "fixed_interval": "1h", "timezone": "UTC" } }
                ],
                "aggregations": {
                  "alertCount": { "value_count": { "field": "alertId" } },
                  "readingCountTotal": { "sum": { "field": "readingCount" } },
                  "minReadingValue": { "min": { "field": "minReadingValue" } },
                  "maxReadingValue": { "max": { "field": "maxReadingValue" } },
                  "firstWindowStart": { "min": { "field": "windowStart" } },
                  "lastWindowEnd": { "max": { "field": "windowEnd" } }
                }
              }
            }
          }
        ],
        "transitions": []
      }
    ]
  }
}
"@
}

function Get-DeletePolicyJson {
    param([Parameter(Mandatory)][string]$PolicyId, [Parameter(Mandatory)][string]$Age, [Parameter(Mandatory)][string]$Description)
    @"
{
  "policy": {
    "policy_id": "$PolicyId",
    "description": "$Description",
    "default_state": "hold",
    "states": [
      {
        "name": "hold",
        "actions": [],
        "transitions": [ { "state_name": "deleted", "conditions": { "min_index_age": "$Age" } } ]
      },
      { "name": "deleted", "actions": [ { "delete": {} } ], "transitions": [] }
    ]
  }
}
"@
}

# Every transform target gets an explicit mapping, plus the field of Rule A when it is a field of the
# alert document.
$SummaryTargetMapping = @"
{
  "settings": { "number_of_replicas": 0 },
  "mappings": {
    "dynamic": false,
    "properties": {
      "alertId": { "type": "keyword" },
      "sensorId": { "type": "keyword" },
      "sharedSubgraphRef": { "type": "keyword" },
      "windowStart": { "type": "date", "format": "epoch_millis" },
      "windowEnd": { "type": "date", "format": "epoch_millis" },
      "readingCount": { "type": "integer" },
      "minReadingTimestamp": { "type": "long" },
      "maxReadingTimestamp": { "type": "long" },
      "minReadingValue": { "type": "float" },
      "maxReadingValue": { "type": "float" }$attrMappingJson
    }
  }
}
"@
$AggregateTargetMapping = @"
{
  "settings": { "number_of_replicas": 0 },
  "mappings": {
    "dynamic": false,
    "properties": {
      "sensorId": { "type": "keyword" },
      "sharedSubgraphRef": { "type": "keyword" },
      "bucketStart": { "type": "date", "format": "epoch_millis" },
      "bucketEnd": { "type": "date", "format": "epoch_millis" },
      "alertCount": { "type": "integer" },
      "readingCountTotal": { "type": "long" },
      "minReadingValue": { "type": "float" },
      "maxReadingValue": { "type": "float" },
      "firstWindowStart": { "type": "date", "format": "epoch_millis" },
      "lastWindowEnd": { "type": "date", "format": "epoch_millis" }$attrMappingJson
    }
  }
}
"@
# Tombstone document shape is registered verbatim (design-lock section 1, rung R3).
$TombstoneMapping = @"
{
  "settings": { "number_of_replicas": 0 },
  "mappings": {
    "dynamic": false,
    "properties": {
      "sourceIndex": { "type": "keyword" },
      "policyId": { "type": "keyword" },
      "demotedAt": { "type": "date", "format": "epoch_millis" },
      "alertCountTotal": { "type": "long" },
      "readingCountTotal": { "type": "long" },
      "sensorCount": { "type": "long" },
      "firstWindowStart": { "type": "date", "format": "epoch_millis" },
      "lastWindowEnd": { "type": "date", "format": "epoch_millis" },
      "ladderPath": { "type": "keyword" }
    }
  }
}
"@

function New-TargetIndex {
    param([Parameter(Mandatory)][string]$Index, [Parameter(Mandatory)][string]$MappingJson, [Parameter(Mandatory)][string]$Label)
    Invoke-OsJson -Method PUT -Path "/$Index" -Body $MappingJson | Out-Null
    $script:CreatedIndices.Add($Index)
    Invoke-Os -Path "/$Index/_mapping" -SaveTo (Join-Path $RunDir "target-mapping-$Label.json") | Out-Null
    Write-Step "created target '$Index' with an explicit mapping"
}

# ============================================================================================
# THE ARMS (design-lock section 3)
# ============================================================================================
try {
    $manifest.startedAtUtc = (Get-Date).ToUniversalTime().ToString('o')
    Save-Manifest
    Resolve-QuerySamples
    Save-Manifest

    switch ($Arm) {

        # ------------------------------------------------------------------------------------
        # K -- keep-everything: no policy. Baseline bytes + baseline query answers on the
        # original. This is the plan's reference for H2 (design-lock section 3). The checks in this
        # script use the full-detail copy of the same run (docs/preregistration.md, section 9, item 4).
        # ------------------------------------------------------------------------------------
        'K' {
            Invoke-QuerySet -Index $SourceIndex -Tier 'detailed' -Label 'detailed-armk'
            Measure-TierStorage -Index $SourceIndex -Label 'detailed-armk'
            Measure-TierStorage -Index $SubgraphIndex -Label 'subgraphs-armk'
        }

        # ------------------------------------------------------------------------------------
        # L -- the full 3-rung ladder on its own clone. Design-lock sections 1, 3.
        # ------------------------------------------------------------------------------------
        'L' {
            New-CloneOfSource
            New-TargetIndex -Index $SummaryIndex -MappingJson $SummaryTargetMapping -Label 'summary'
            New-TargetIndex -Index $AggregateIndex -MappingJson $AggregateTargetMapping -Label 'aggregate'

            # Pre-demotion baseline: detailed-tier storage and queries on the clone.
            Invoke-QuerySet -Index $CloneIndex -Tier 'detailed' -Label 'detailed'
            Measure-TierStorage -Index $CloneIndex -Label 'detailed'
            Measure-TierStorage -Index $SubgraphIndex -Label 'subgraphs'

            # --- Rung R1: DETAILED -> SUMMARY --------------------------------------------------
            New-IsmPolicy -PolicyId $PolicyR1 -PolicyJson (Get-R1PolicyJson -Age $AgeR1)
            Invoke-PolicyRung -Index $CloneIndex -PolicyId $PolicyR1 -AgeMs $a1Ms -RungLabel 'r1' -IsDone {
                (Get-IndexDocCount -Index $SummaryIndex) -eq $manifest.distinctAlertIdCount
            }
            Wait-TransformsIdle -Label 'r1'
            Save-IsmEvidence -Index $CloneIndex -Label 'r1'
            Save-TransformExplains -TargetIndex $SummaryIndex -Label 'r1'
            Invoke-QuerySet -Index $SummaryIndex -Tier 'summary' -Label 'summary'
            $r1Fails = Test-RungR1 -BaselineLabel 'detailed' -SummaryLabel 'summary'
            Assert-RungPassed -Rung 'R1' -Fails $r1Fails -VerdictFile 'rung-r1-verdict.txt'
            Measure-TierStorage -Index $SummaryIndex -Label 'summary'
            Remove-RunIndex -Index $CloneIndex -Why 'R1 complete + verified'

            # --- Rung R2: SUMMARY -> AGGREGATE -------------------------------------------------
            New-IsmPolicy -PolicyId $PolicyR2 -PolicyJson (Get-R2PolicyJson -Age $AgeR2)
            Invoke-PolicyRung -Index $SummaryIndex -PolicyId $PolicyR2 -AgeMs $a2Ms -RungLabel 'r2' -IsDone {
                (Get-IndexDocCount -Index $AggregateIndex) -eq $manifest.predictedGroupCountG
            }
            Wait-TransformsIdle -Label 'r2'
            Save-IsmEvidence -Index $SummaryIndex -Label 'r2'
            Save-TransformExplains -TargetIndex $AggregateIndex -Label 'r2'
            # bucketEnd fill: the registered operator keeps bucketStart AND bucketEnd (section 1,
            # rung R2); the ISM transform can emit only the bucket key, so the harness fills
            # bucketEnd = bucketStart + 1h by update_by_query BEFORE any measurement. Post-transform
            # constant-field fill, disclosed here and in the manifest; the grouping itself is
            # policy-implemented.
            $ubq = Invoke-OsJson -Method POST -Path "/$AggregateIndex/_update_by_query?refresh=true" -Body @'
{"script":{"lang":"painless","source":"long bs = ((Number) ctx._source.bucketStart).longValue(); ctx._source.bucketEnd = bs + 3600000L;"}}
'@
            if ($ubq.failures.Count -gt 0) { throw "bucketEnd fill failed on $($ubq.failures.Count) documents" }
            $manifest.rungWindows['r2-bucketEndFill'] = "update_by_query updated=$($ubq.updated) (constant filled in after the transform)"
            Invoke-QuerySet -Index $AggregateIndex -Tier 'aggregate' -Label 'aggregate'
            $r2Fails = Test-RungR2 -SummaryLabel 'summary' -AggregateLabel 'aggregate'
            Assert-RungPassed -Rung 'R2' -Fails $r2Fails -VerdictFile 'rung-r2-verdict.txt'
            Measure-TierStorage -Index $AggregateIndex -Label 'aggregate'
            Remove-RunIndex -Index $SummaryIndex -Why 'R2 complete + verified'

            # --- Rung R3: AGGREGATE -> NONE (tombstone) ----------------------------------------
            # Mechanism per the registered fallback (section 1, rung R3): the tombstone document is
            # computed and written by this script, then the ISM policy performs the delete on the
            # age condition. Disclosed in manifest.r3Mechanism; never presented as policy-implemented.
            $tsExists = Invoke-Os -Path "/$TombstoneIndex" -AllowNotFound
            if ($null -eq $tsExists) {
                Invoke-OsJson -Method PUT -Path "/$TombstoneIndex" -Body $TombstoneMapping | Out-Null
                Write-Step "created tombstone index '$TombstoneIndex'"
                # deliberately NOT added to CreatedIndices-for-deletion: tombstones persist
            }
            $agg = Invoke-OsJson -Method POST -Path "/$AggregateIndex/_search" -Body @'
{"size":0,"aggs":{"alerts":{"sum":{"field":"alertCount"}},"readings":{"sum":{"field":"readingCountTotal"}},"first":{"min":{"field":"firstWindowStart"}},"last":{"max":{"field":"lastWindowEnd"}}}}
'@
            $sensorCount = Get-CompositeGroupCount -Index $AggregateIndex -SourcesJson '[{"sensorId":{"terms":{"field":"sensorId"}}}]'
            $tombstone = [ordered]@{
                sourceIndex       = $AggregateIndex
                policyId          = $PolicyR3
                demotedAt         = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
                alertCountTotal   = [long]$agg.aggregations.alerts.value
                readingCountTotal = [long]$agg.aggregations.readings.value
                sensorCount       = $sensorCount
                firstWindowStart  = [long]$agg.aggregations.first.value
                lastWindowEnd     = [long]$agg.aggregations.last.value
                ladderPath        = @('DETAILED', 'SUMMARY', 'AGGREGATE', 'NONE')
            }
            $tombstoneJson = $tombstone | ConvertTo-Json -Depth 5
            $tsResp = Invoke-OsJson -Method POST -Path "/$TombstoneIndex/_doc?refresh=true" -Body $tombstoneJson
            [System.IO.File]::WriteAllText((Join-Path $RunDir 'tombstone-doc.json'), $tombstoneJson)
            $manifest.rungWindows['r3-tombstoneDocId'] = $tsResp._id
            Write-Step "tombstone written to '$TombstoneIndex' (_id $($tsResp._id)) BEFORE delete-policy attach"

            New-IsmPolicy -PolicyId $PolicyR3 -PolicyJson (Get-DeletePolicyJson -PolicyId $PolicyR3 -Age $AgeR3 `
                -Description "staged-provenance-reduction rung R3 (AGGREGATE -> NONE, ISM delete; tombstone scripted separately, disclosed; design-lock section 1). Run $RunId.")
            Invoke-PolicyRung -Index $AggregateIndex -PolicyId $PolicyR3 -AgeMs $a3Ms -RungLabel 'r3' -IsDone {
                $null -eq (Invoke-Os -Path "/$AggregateIndex" -AllowNotFound)
            }
            # ISM performed the delete; record it in the ledger without calling DELETE ourselves.
            $script:DeletedIndices.Add($AggregateIndex)
            Save-IsmEvidence -Index $AggregateIndex -Label 'r3'
            # R3 verification: index gone, tombstone resolvable with the registered fields.
            $r3Fails = New-Object System.Collections.Generic.List[string]
            if ($null -ne (Invoke-Os -Path "/$AggregateIndex" -AllowNotFound)) { $r3Fails.Add('R3: aggregate index still exists') }
            $tsBack = Invoke-OsJson -Path "/$TombstoneIndex/_doc/$($tsResp._id)" -AllowNotFound
            if ($null -eq $tsBack -or -not $tsBack.found) { $r3Fails.Add('R3: tombstone document not retrievable') }
            Assert-RungPassed -Rung 'R3' -Fails $r3Fails -VerdictFile 'rung-r3-verdict.txt'
            # Q6 at NONE: the tombstone attestation is the answer (section 5, Q6).
            Invoke-Os -Method POST -Path "/$TombstoneIndex/_search" `
                -Body "{""query"":{""term"":{""sourceIndex"":""$AggregateIndex""}}}" `
                -SaveTo (Join-Path $RunDir 'q6-tombstone.json') | Out-Null
            Measure-TierStorage -Index $TombstoneIndex -Label 'tombstones'
        }

        # ------------------------------------------------------------------------------------
        # D -- delete-at-age at a1 (the baseline that keeps nothing: zero bytes past threshold,
        # zero answers). Design-lock section 3. No tombstone -- that is the contrast.
        # ------------------------------------------------------------------------------------
        'D' {
            New-CloneOfSource
            Invoke-QuerySet -Index $CloneIndex -Tier 'detailed' -Label 'detailed'
            Measure-TierStorage -Index $CloneIndex -Label 'detailed'
            New-IsmPolicy -PolicyId $PolicyD -PolicyJson (Get-DeletePolicyJson -PolicyId $PolicyD -Age $AgeR1 `
                -Description "staged-provenance-reduction arm D (delete-at-age at a1; design-lock section 3). Run $RunId.")
            Invoke-PolicyRung -Index $CloneIndex -PolicyId $PolicyD -AgeMs $a1Ms -RungLabel 'delete' -IsDone {
                $null -eq (Invoke-Os -Path "/$CloneIndex" -AllowNotFound)
            }
            $script:DeletedIndices.Add($CloneIndex)
            Save-IsmEvidence -Index $CloneIndex -Label 'delete'
            if ($null -ne (Invoke-Os -Path "/$CloneIndex" -AllowNotFound)) { throw "ARM D: clone still exists after delete policy" }
            # After the threshold nothing answers. That is the expected outcome of this arm. When the
            # index is not found, the script writes its own short note, not the answer of the server.
            $gone = Invoke-Os -Path "/$CloneIndex/_count" -AllowNotFound
            [System.IO.File]::WriteAllText((Join-Path $RunDir 'q6-post-delete.json'),
                $(if ($null -eq $gone) { '{"indexExists":false,"note":"arm D past threshold: no index, no answers (design-lock section 3)"}' } else { [string]$gone }))
        }

        # ------------------------------------------------------------------------------------
        # O -- summary only: R1, then nothing. Optional arm. Design-lock section 3.
        # ------------------------------------------------------------------------------------
        'O' {
            New-CloneOfSource
            New-TargetIndex -Index $SummaryIndex -MappingJson $SummaryTargetMapping -Label 'summary'
            Invoke-QuerySet -Index $CloneIndex -Tier 'detailed' -Label 'detailed'
            Measure-TierStorage -Index $CloneIndex -Label 'detailed'
            New-IsmPolicy -PolicyId $PolicyR1 -PolicyJson (Get-R1PolicyJson -Age $AgeR1)
            Invoke-PolicyRung -Index $CloneIndex -PolicyId $PolicyR1 -AgeMs $a1Ms -RungLabel 'r1' -IsDone {
                (Get-IndexDocCount -Index $SummaryIndex) -eq $manifest.distinctAlertIdCount
            }
            Wait-TransformsIdle -Label 'r1'
            Save-IsmEvidence -Index $CloneIndex -Label 'r1'
            Save-TransformExplains -TargetIndex $SummaryIndex -Label 'r1'
            Invoke-QuerySet -Index $SummaryIndex -Tier 'summary' -Label 'summary'
            $r1Fails = Test-RungR1 -BaselineLabel 'detailed' -SummaryLabel 'summary'
            Assert-RungPassed -Rung 'R1' -Fails $r1Fails -VerdictFile 'rung-r1-verdict.txt'
            Measure-TierStorage -Index $SummaryIndex -Label 'summary'
            Remove-RunIndex -Index $CloneIndex -Why 'R1 complete + verified (arm O: then nothing)'
            # The summary target is the arm's final state; it has been measured and verified above,
            # and a completed run removes its own indices.
            Remove-RunIndex -Index $SummaryIndex -Why 'arm O final tier measured + verified; run-scoped index removed'
        }
    }

    Invoke-Os -Path '/_cat/indices?v&bytes=b' -SaveTo (Join-Path $RunDir 'cluster-indices-after.txt') | Out-Null
    $manifest.status = 'completed'
}
catch {
    $manifest.status = 'failed'
    $manifest.failure = "$_"
    throw
}
finally {
    # Cleanup of run-scoped ISM policies: their JSON is preserved verbatim in the run directory
    # (policy-*.json); the live cluster copies are removed so no stray policy outlives the run.
    foreach ($pid_ in $script:CreatedPolicies) {
        try { Invoke-Os -Method DELETE -Path "/_plugins/_ism/policies/$pid_" -AllowNotFound | Out-Null } catch { Write-Warning "policy cleanup '$pid_' failed: $_" }
    }
    # ISM's transform action creates internal transform jobs that outlive the policy. Delete any whose
    # source or target index belongs to this run, so that no transform job of the run stays on the cluster.
    # Their stats/explain output is already captured in the run directory before this point.
    try {
        $tj = Invoke-Os -Path '/_plugins/_transform?size=100' -AllowNotFound
        if ($null -ne $tj) {
            foreach ($t in ((ConvertFrom-Json ([string]$tj)).transforms)) {
                $tt = Get-Prop $t 'transform'
                if ($null -eq $tt) { $tt = $t }
                $srcI = [string](Get-Prop $tt 'source_index'); $tgtI = [string](Get-Prop $tt 'target_index')
                if ($srcI.StartsWith("$NamePrefix-") -or $tgtI.StartsWith("$NamePrefix-")) {
                    Invoke-Os -Method DELETE -Path "/_plugins/_transform/$($t._id)" -AllowNotFound | Out-Null
                }
            }
        }
    } catch { Write-Warning "transform-job cleanup failed: $_" }
    $manifest.endedAtUtc = (Get-Date).ToUniversalTime().ToString('o')
    Save-Manifest
    Write-Step "-- manifest written: $(Join-Path $RunDir 'manifest.json') (status=$($manifest.status), preregCommit $PreregCommit) --"
    if ($manifest.status -ne 'completed') {
        Write-Warning "RUN DID NOT COMPLETE (status=$($manifest.status)). This directory is NOT usable as study data."
    }
}
