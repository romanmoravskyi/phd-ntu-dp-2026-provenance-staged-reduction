<#
.SYNOPSIS
  Copies the job jar into the Flink JobManager and submits the dataset job.

.DESCRIPTION
  Build the jar first: mvn -B package in the root folder of the repository. Submit the job only once:
  two running jobs would both read the whole input and store every alert twice.

.PARAMETER JarPath
  Path of the jar. The default is the build output of the job.

.PARAMETER RunId
  Suffix of the job name. The default contains the current UTC time.

.PARAMETER DryRun
  Prints the commands and contacts nothing.
#>
[CmdletBinding()]
param(
    [string]$JarPath,
    [string]$RunId = ("dataset-" + (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")),
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
# Not a parameter default: with "powershell -File" Windows PowerShell 5.1 has no $PSScriptRoot there.
if (-not $JarPath) {
    $JarPath = Join-Path $PSScriptRoot "../src/jobs/prov-aging-dataset-job/target/prov-aging-dataset-job-1.0.0.0.jar"
}
if ($DryRun) { $resolvedJar = $JarPath }
elseif (Test-Path $JarPath) { $resolvedJar = (Resolve-Path $JarPath).Path }
else { throw "Jar '$JarPath' does not exist. Build it first: mvn -B package in the root folder of the repository." }
$containerJar = "/tmp/prov-aging-dataset-job-1.0.0.0.jar"

# Native executables (docker/flink) write harmless startup and compatibility warnings to stderr.
# Windows PowerShell 5.1 wraps that stderr into a NativeCommandError, which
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

$jobArgs = @(
    "--job.type", "storage-provenance",
    "--run.id", $RunId,
    "--source.bootstrap.servers", "staged-kafka-broker:29092",
    "--source.topic", "input.senml-readings",
    "--source.group", "prov-aging-dataset-readings",
    "--source.senml.obis.codes", "1-0:1.7.0",
    "--source.senml.timestamp.source", "pack",
    "--source.metadata.topic", "input.sensor-metadata",
    "--source.metadata.group", "prov-aging-dataset-metadata",
    "--processing.windows.size.seconds", "60",
    "--sink.bootstrap.servers", "staged-kafka-broker:29092",
    "--sink.topic", "output.sensor-anomaly-alert",
    "--sink.opensearch.hostname", "staged-opensearch-node",
    "--sink.opensearch.port", "9200",
    "--sink.opensearch.batch.size", "100",
    "--sink.opensearch.batch.interval.milliseconds", "1000",
    "--sink.opensearch.aggregated-readings.index", "sensor-readings.aggregated",
    "--sink.opensearch.provenance.detailed.alias", "provenance-detailed-write",
    "--sink.opensearch.provenance.summary.alias", "provenance-summary-write",
    "--sink.opensearch.provenance.subgraphs.alias", "provenance-subgraphs-write",
    "--control.source.type", "scheduled",
    "--control.schedule", "0s:DETAILED",
    "--control.poll.ms", "2000",
    "--dedup.enabled", "true",
    "--dedup.cache.maxEntries", "10000",
    "--storage.coordinator.enabled", "true",
    "--storage.coordinator.min.action.interval.ms", "60000",
    "--storage.coordinator.refresh.relax.enabled", "true",
    "--storage.coordinator.refresh.recheck.interval.ms", "30000"
)

if ($DryRun) {
    Write-Host "DRYRUN> docker cp $resolvedJar staged-flink-jobmanager:$containerJar"
    Write-Host "DRYRUN> docker exec staged-flink-jobmanager flink run -d -c org.romanmoravskyi.phd.JobRunner $containerJar $($jobArgs -join ' ')"
    return
}

Invoke-NativeStep -FailureMessage "Failed to copy '$resolvedJar' into the Flink JobManager." -Command {
    docker cp $resolvedJar "staged-flink-jobmanager:$containerJar"
}

Invoke-NativeStep -FailureMessage "Flink job submission failed." -Command {
    docker exec staged-flink-jobmanager flink run -d -c org.romanmoravskyi.phd.JobRunner $containerJar @jobArgs
}
