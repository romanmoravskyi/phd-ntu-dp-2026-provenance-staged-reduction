# Load generator

A .NET 10 console program that plays the role of a set of smart electricity meters. It sends two kinds of Avro messages to
Kafka:

- `input.senml-readings`: one `SenMLPack` per meter every `--pack-seconds`. The fields follow the SenML data model
  (RFC 8428), the encoding is Avro binary.
- `input.sensor-metadata`: one `SensorMetadata` record per meter at the start, and later updates for a share of the meters.

All data are synthetic. The register names are real OBIS codes with their usual units. The meters, locations, regions,
values and anomalies are generated from `--seed`.

```powershell
dotnet build .\PhD.ProvAging.LoadDriver.csproj
dotnet run --no-build --project .\PhD.ProvAging.LoadDriver.csproj -- --self-check --compression-factor 1
dotnet run --no-build --project .\PhD.ProvAging.LoadDriver.csproj -- --compression-factor 1 --minutes 4 --bootstrap 127.0.0.1:9112
```

`--self-check` needs no Kafka. To create the dataset of the article, use `experiments/run/Run-DatasetGeneration.ps1`, which
passes all parameters.

## Packs and readings

The program counts **packs** (`readingProduced`, `readingDropped`). A pack has seven records: one for cumulative energy, and
power, voltage and current at the offsets 0 s and 30 s. The Flink job keeps only the active power (OBIS `1-0:1.7.0`), so
each pack gives **two stored readings**. The main dataset has 40,000 packs and 80,000 stored readings.

## Parameters

| parameter | default | meaning |
|---|---|---|
| `--compression-factor` | none, required | how fast the time of the profile runs; one second of the run is `1800 * factor` seconds of the profile |
| `--meters` | 5000 | number of meters |
| `--locations`, `--locations-per-region` | 100, 10 | locations and their grouping into regions |
| `--minutes` | 3 | duration |
| `--pack-seconds` | 30 | time between two packs of one meter |
| `--profile-start` | 2013-01-01T00:00:00Z | start time in the profile |
| `--seed` | 12345 | seed of all generated values |
| `--anomaly-share` | 0.0 | share of meters with injected anomalies |
| `--anomaly-offset-min` | 1 | minutes before the anomalies start |
| `--anomaly-region` | all | limits the anomalies to one region, for example `region-03` |
| `--anomaly-mode` | `edge` | `edge` keeps the anomalous values, `sustained` alternates them with normal ones |
| `--metadata-update-share`, `--metadata-update-min` | 0.05, 5 | share of meters that get a new version of their metadata (only its time changes), and how often (minutes) |
| `--bootstrap` | localhost:9092 | Kafka address |
| `--profile` | `profiles/lcl-diurnal.csv` | load profile, see [profiles/README.md](profiles/README.md) |

When the send queue is full, a message is dropped and counted. At the end the program prints
`LOADDRIVER_DROPPED <count>`. A dataset is complete only when this count is 0.
