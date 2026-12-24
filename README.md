# Staged reduction of stored data provenance

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25597075.svg)](https://doi.org/10.5281/zenodo.25597075)

Code, experiment scripts and raw data of a published article:

> R. Moravskyi, Y. Levus. Improvement of a Data Provenance Storage Method by Staged Reduction of Detail in Stored Records.
> *Information Technology: Computer Science, Software Engineering and Cyber Security*, no. 4, pp. 308–315, 2026.
> https://doi.org/10.32782/IT/2026-4-32

A stream-processing job raises alerts and stores the provenance of each alert: which readings caused it, from which meter,
in which time window. These records grow with time. The usual answer is to delete them at a certain age. The method in this
repository reduces them in stages instead. The older a record is, the less detail it keeps, and each stage still answers a
known set of audit queries.

```mermaid
flowchart LR
    F["Full detail<br/>1 record per alert,<br/>with every reading"] -->|age 1| S["Summary<br/>1 record per alert"]
    S -->|age 2| A["Aggregate<br/>1 record per meter,<br/>metadata block and hour"]
    A -->|age 3| T["Deletion<br/>1 audit tombstone"]
```

| Stored state | What is kept | Queries answered |
|---|---|---|
| Full detail | every reading, the window, the link to shared metadata | 1 to 6 |
| Summary | alert, meter, window, number of readings, their value and time range, link to shared metadata | 1 to 6 (query 1 as count and ranges) |
| Aggregate | meter, hour, number of alerts and readings, value and time range, link to shared metadata | 4 to 6 |
| Tombstone | the fact that the provenance existed, with totals | 6 |

In the runs the three ages were 10, 20 and 30 minutes. The ages planned first were 1, 2 and 3 days. They were never run, so the
data says nothing about operation over days.

The six queries: (1) the readings behind an alert; (2) its meter, region, location and shared metadata; (3) its exact window;
(4) the number of alerts and the value range of a meter over a period; (5) the meters of a region or metadata block that
raised alerts; (6) whether provenance existed, and its audit history.

"Shared metadata" means one block with the location and region of a group of meters. Many alerts point to the same block. The code
calls such a block a subgraph.

The reduction runs inside OpenSearch 2.15.0 through index state management policies and transforms. The provenance
library that creates the detailed records is [`phd-urd`](https://github.com/romanmoravskyi/phd-urd). Version 1.0.0 is included in
`src/libs/phd-urd`, so nothing else has to be cloned.

## Check the published numbers

You need only Python 3.9 or newer. No Docker, no build, no packages.

```
python analysis/check_article_numbers.py
```

The script reads the raw files in `data/`, recomputes Table 1 and the other numbers of the article, and compares them with
the printed values. It ends with exit code 0 when everything matches. `data/SHA256SUMS`
shows whether the files themselves are unchanged. Expected Table 1:

| Storage state | Denominator | Rep. 1 | Rep. 2 | Rep. 3 | Range fixed in advance | Retained queries |
|---|---|---|---|---|---|---|
| Per-alert summary | Detailed bytes | 0.5138 | 0.5140 | 0.5140 | 0.4110–0.6166 | 6 of 6 |
| Per-meter aggregate | Summary bytes | 0.1597 | 0.1596 | 0.1596 | 0.1276–0.1915 | 3 of 6 |
| Deletion plus tombstone | Aggregate bytes | 0.00649 | N/C | N/C | 0.00520–0.00779 | 1 of 6 |

N/C means not comparable: later runs added their tombstones to the same index.

With `--gates` the script also runs the checks of the study's own analysis: 164 of 165 pass. One is expected to fail: the plan
asked for a third repetition if the first two differed by more than the two size readings of the calibration did. That difference
was zero, so any difference fails the check. The third repetition was run. Lines marked INFO give ratios to which no range applies.

## Requirements

| For | You need |
|---|---|
| checking the numbers | Python 3.9+ |
| building | JDK 17, Maven 3.9, .NET SDK 10, Git |
| running the experiment | the above, Docker with Compose, about 8 GB of free memory, PowerShell |

The runs were made on Windows 11 with Windows PowerShell 5.1 and Docker Desktop, on a laptop with an Intel Core Ultra 7 155H
and 32 GB of memory. The scripts have not been tried in PowerShell 7 or on Linux.

On Windows, clone into a short folder such as `C:\work`, or allow long paths first:

```powershell
git config --global core.longpaths true
```

## Get the code

```
git clone https://github.com/romanmoravskyi/phd-ntu-dp-2026-provenance-staged-reduction.git
cd phd-ntu-dp-2026-provenance-staged-reduction
```

## Build

From the root of the repository, in PowerShell:

```powershell
mvn -B package
dotnet build src\experiments\shared\load-driver\PhD.ProvAging.LoadDriver.csproj
dotnet run --no-build --project src\experiments\shared\load-driver\PhD.ProvAging.LoadDriver.csproj -- --self-check --compression-factor 1
```

Maven builds two modules: the provenance library in `src/libs/phd-urd` and the Flink job. With an empty local Maven repository this
took 1.5 minutes. The self-check of the generator prints a line that starts with `SELF_CHECK_PASS`. The job has no unit tests.

## Run the experiment

The scripts need a Git clone, not a downloaded archive, because they record commit hashes. If Windows blocks them, run
`Set-ExecutionPolicy -Scope Process Bypass` first. Add `-DryRun` to any PowerShell script below to print its commands
without contacting anything.

**1. Start the stack:**

```powershell
docker compose -f deploy\docker-compose.yml up -d
```

Wait about a minute. When this command answers, OpenSearch is ready:

```powershell
Invoke-RestMethod http://127.0.0.1:9220/_cluster/health
```

Then create the topics and indices and start the Flink job. If the first script reports that Kafka does not answer, wait a little and run it
again:

```powershell
.\deploy\Initialize-DatasetStack.ps1
.\deploy\Submit-DatasetJob.ps1
```

Ports used on your machine: OpenSearch 9220 and 9620, Flink 8101, 9269 and 9270, Kafka 9112, Kafka UI 8100, OpenSearch Dashboards
5621, Prometheus 9110, Grafana 3020. The stack has no access control, so these ports are open to
your own machine only (127.0.0.1).

**2. Generate the main dataset**, about 9 minutes. The generation has to fit into one UTC hour, because the aggregate groups by hour. The
script waits for the next hour if needed.

```powershell
.\experiments\run\Run-DatasetGeneration.ps1
```

**3a. Short run**, about 34 minutes: the reference (K) and one staged reduction (L). It prints the three storage ratios next to the
ranges of Table 1.

```powershell
.\experiments\run\Run-Quick.ps1
```

**3b. Full run**, about 2 hours 40 minutes with the large dataset, plus about 30 minutes to generate that dataset:

```powershell
.\experiments\Initialize-LargeDataset.ps1
.\experiments\run\Run-DatasetGeneration.ps1 -Large
.\experiments\run\Run-MainRun-Queue.ps1
.\experiments\run\Run-ThirdL.ps1
```

Without the large dataset, leave out the first two commands and call `Run-MainRun-Queue.ps1 -SkipLarge`. `Run-Calibration.ps1`
repeats the calibration on the main dataset.

Results go to `results/<date>-<campaign>/<run>/`, which Git ignores. The files are those described in [`data/README.md`](data/README.md).
There the name of the run is a prefix instead of a folder.

**4. Stop the stack.** `-v` also deletes the generated data:

```powershell
docker compose -f deploy\docker-compose.yml down -v
```

`experiments/Run-Aging-Arm.ps1` is the harness that performs one run. The other scripts call it. It has no `-DryRun`. Do not use the computer for other
work during a run if you want to compare the cost of the transitions.

## What will differ on your machine

- **Bytes.** Alert identifiers are random UUIDs and window times come from the clock, so sizes change a little from
  one dataset to the next. The ratios should stay inside the ranges of Table 1.
- **The large dataset.** The script expects the same number of alerts as in the article, 20,000 in the main dataset and 118,603 in the large one,
  and stops with an error if it differs. The large dataset can have other numbers of metadata blocks and aggregate records: the article has 484 and
  6,017, a later test run with this repository gave 566 and 6,390. The reason is in the first window: a reading that arrives before the new
  metadata of its meter is stored with the metadata from the main dataset. Every such meter adds one aggregate record, and their old metadata
  add at most 100 blocks.
- **Milliseconds.** The cost of a transition depends on the machine and on its load. On the same large dataset the calibration
  run took 4,905 ms and 301 ms, and the run in the article took 3,827 ms and 239 ms.

## Data

[`data/README.md`](data/README.md) explains the file names, the runs, the unsuccessful calibration attempts, the commit hashes
found in the files and the two text replacements made for publication. In short:

The scripts call each kind of run an arm and name it by a letter:

| Arm | Run | In the article |
|---|---|---|
| K | nothing is reduced | full-detail reference |
| L | staged reduction | the evaluated method |
| D | deletion at the first age threshold | delete-at-age baseline |
| O | summary only | not reported |

The article calls the dataset, thresholds and ranges pre-registered. [`docs/preregistration.md`](docs/preregistration.md) is an
excerpt of that plan. The full plan is in a private repository, so its dates cannot be checked from outside.

The original index of 20,000 alerts was not exported. It can be generated again, but not byte for byte.

## Notes on the article

These notes add detail that the article does not give or gives differently.

- **Precision of the comparison.** The article says that values are compared at double precision. The full records store
  values as `double`. In the summary and the aggregate the minimum and maximum have the type `float`, and the harness compares
  them as `float` (32 bits). "No incorrect answer" therefore holds at 32-bit precision. The script above repeats 243
  comparisons from the stored answers. At 32 bits none differs. At double precision 24 differ, all of them the minimum or maximum of
  query 4 on the aggregate, for example 513.6181634826552 and 513.6181640625.
- **Readings and packs.** The article gives 40,000 and 240,000 readings. These are packs: the generator sends one pack
  per meter every 30 seconds, and each pack holds two power values that the job keeps. The stored records hold 80,000 readings in the
  main dataset and 474,412 in the large one. The storage ratios do not depend on this unit.
- **Sample of checked answers.** The number of documents was checked for the whole index. The answers to the queries were checked on
  a sample: 3 alerts, 3 meters and 3 metadata blocks per run.
- **What each state was compared with.** The article says that every query was checked against the full-detail records and that each state
  refused the rest. During the runs the harness compared the summary with the full detail for queries 1, 2, 3 and 5, and the aggregate with the summary.
  The script above compares both with the full detail. After the deletion only query 6 was run. The other queries have no index left to answer them.
  Query 5 was run for a metadata block, not for a region.
- **Ratios of the large dataset.** The ranges of Table 1 do not apply to it, and the article does not report its ratios. The summary took 0.5381 of the
  full detail and the aggregate 0.0355 of the summary, which is below the range of 0.1276 to 0.1915. One meter has up to 24 alerts in an hour there, and 4 in the
  main dataset, so one aggregate record replaces more summaries.
- **Where the alerts come from.** The article says that a generator supplied the alert records, not a live stream processor. Here the
  generator is a pair: a program that sends meter readings, and a Flink job that raises the alerts and stores their provenance. Both ran before
  the experiment and were then stopped. No stream was processed during the measured runs.
- **Window bounds.** `windowStart` and `windowEnd` are the times of the first and the last reading of a window. They are not the
  borders of the 60-second window of the job.
- **One extra update.** After the transform to the aggregate, the harness fills in the end of the hour (`bucketEnd`) in every aggregate record. The size is
  measured after this update. The 239 ms of the article do not include it.
- **Alerts in the main dataset.** The threshold of the job is low, so in the main dataset each meter gives one alert per minute. That
  makes 5,000 × 4 = 20,000 alerts. The share of anomalous meters in the generator does not change this number.

## Changes made for this repository

The code comes from the state of the study repository that produced the main runs. For publication:

- comments and messages were rewritten so that they do not refer to private documents;
- containers, volumes and hosts have the prefix `staged-` in place of `pav2-`;
- the OpenSearch cluster has a new name, all ports are open to the local machine only, an unused Kafka listener on port 9113 was removed, and
  the scripts use 127.0.0.1 in place of `localhost`;
- the versions of the Kafka UI, Prometheus and Grafana images are fixed. The original stack took the newest ones. They take no part in the
  measurements;
- the scripts for the dataset generation, the main queue and the third repetition start the same runs with the same parameters, but no longer
  depend on the author's folders and dates. `Run-Calibration.ps1` replaces three older scripts. `Run-Quick.ps1` and `Common.ps1` are new;
- `experiments/Initialize-LargeDataset.ps1` is new. In the study these steps were done by hand;
- the two scripts in `deploy/` got the `-DryRun` switch;
- a prototype, a script for an unused public dataset, the unused TestNG dependency and the job parameter `storage.tiering.enabled`, which no
  code read, were left out;
- in the Grafana dashboard two panels were left out, and the throughput query and the data source were corrected;
- the generator's Avro schemas have the same namespace as those of the job. The bytes of a message do not contain it;
- the index of window results, which the experiment does not use, stores the minimum and maximum as `double` in place of `long`.

The measuring and comparing logic of the harness was not changed.

## Licence and origin

- Code: [Apache License 2.0](LICENSE). Data in `data/`: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- `GraphAwareAccumulator.java` and the library `phd-urd` contain code derived from GeneaLog and Ananke
  (https://github.com/dmpalyvos/ananke). See [NOTICE](NOTICE).
- To cite this work, cite the article above. [`CITATION.cff`](CITATION.cff) has the details.
- Releases of this repository are archived on Zenodo: https://doi.org/10.5281/zenodo.25597075
