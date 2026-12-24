<#
.SYNOPSIS
  Creates the Kafka topics, the index templates and the first indices in the running stack.

.DESCRIPTION
  Run it once after "docker compose -f deploy/docker-compose.yml up -d". It can be run again: existing
  topics and indices stay as they are.

.PARAMETER DryRun
  Prints the commands and contacts nothing.
#>
[CmdletBinding()]
param(
    [string]$KafkaContainer = "staged-kafka-broker",
    [string]$OpenSearchUrl = "http://127.0.0.1:9220",
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"

# Native executables (docker/kafka-topics/flink/curl) write harmless startup and compatibility
# warnings to stderr. Windows PowerShell 5.1 wraps that stderr into a NativeCommandError, which
# $ErrorActionPreference = "Stop" then promotes to a terminating exception before the exit code
# can even be checked. Run each native command with $ErrorActionPreference temporarily relaxed so
# the warning stays visible on-screen but does not abort the script, then judge success purely by
# $LASTEXITCODE, which reflects the command's real exit status.
function Invoke-NativeStep {
    param(
        [Parameter(Mandatory)][scriptblock]$Command,
        [Parameter(Mandatory)][string]$FailureMessage
    )
    $previousEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        & $Command
    }
    finally {
        $ErrorActionPreference = $previousEap
    }
    if ($LASTEXITCODE -ne 0) {
        throw "$FailureMessage (exit code $LASTEXITCODE)"
    }
}

$topics = @("input.senml-readings", "input.sensor-metadata", "output.sensor-anomaly-alert")
$templates = [ordered]@{
    "provenance-detailed" = "opensearch/provenance/index-template.provenance-detailed.json"
    "provenance-summary" = "opensearch/provenance/index-template.provenance-summary.json"
    "provenance-subgraphs" = "opensearch/provenance/index-template.provenance-subgraphs.json"
    "sensor-readings-aggregated" = "opensearch/index-template.sensor-readings.aggregated.json"
}

$bootstrapIndices = [ordered]@{
    "provenance-detailed-000001" = "provenance-detailed-write"
    "provenance-summary-000001" = "provenance-summary-write"
    "provenance-subgraphs-000001" = "provenance-subgraphs-write"
}

if ($DryRun) {
    foreach ($topic in $topics) {
        Write-Host "DRYRUN> docker exec $KafkaContainer kafka-topics --bootstrap-server staged-kafka-broker:29092 --create --if-not-exists --topic $topic --partitions 8 --replication-factor 1"
    }
    foreach ($entry in $templates.GetEnumerator()) {
        Write-Host "DRYRUN> Invoke-RestMethod -Method Put $OpenSearchUrl/_index_template/$($entry.Key)   # body: deploy/$($entry.Value)"
    }
    foreach ($entry in $bootstrapIndices.GetEnumerator()) {
        Write-Host "DRYRUN> Invoke-RestMethod -Method Put $OpenSearchUrl/$($entry.Key)   # if missing, with the write alias $($entry.Value)"
    }
    return
}

foreach ($topic in $topics) {
    Invoke-NativeStep -FailureMessage "Failed to create Kafka topic '$topic'." -Command {
        docker exec $KafkaContainer kafka-topics --bootstrap-server staged-kafka-broker:29092 --create --if-not-exists --topic $topic --partitions 8 --replication-factor 1
    }
}

foreach ($entry in $templates.GetEnumerator()) {
    $path = Join-Path $PSScriptRoot $entry.Value
    $response = Invoke-RestMethod -Method Put -Uri "$OpenSearchUrl/_index_template/$($entry.Key)" -ContentType "application/json" -Body (Get-Content $path -Raw)
    if (-not $response.acknowledged) {
        throw "OpenSearch did not acknowledge template '$($entry.Key)'."
    }
}

foreach ($entry in $bootstrapIndices.GetEnumerator()) {
    try {
        Invoke-RestMethod -Method Head -Uri "$OpenSearchUrl/$($entry.Key)" | Out-Null
        Write-Host "Index '$($entry.Key)' already exists."
    }
    catch {
        if ($_.Exception.Response.StatusCode.value__ -ne 404) {
            throw
        }
        $body = @{ aliases = @{ $entry.Value = @{ is_write_index = $true } } } | ConvertTo-Json -Depth 4
        $response = Invoke-RestMethod -Method Put -Uri "$OpenSearchUrl/$($entry.Key)" -ContentType "application/json" -Body $body
        if (-not $response.acknowledged) {
            throw "OpenSearch did not acknowledge bootstrap index '$($entry.Key)'."
        }
    }
}

Write-Host "Dataset stack initialized."
