using System.Diagnostics;
using Confluent.Kafka;
using PhD.ProvAging.LoadDriver;
using PhD.ProvAging.LoadDriver.AvroModels;
using PhD.ProvAging.LoadDriver.Serialization;

try
{
    var options = Options.Parse(args);
    var profile = DiurnalProfile.Load(options.ProfilePath);
    if (options.SelfCheck)
    {
        RunSelfCheck(options, profile);
        return 0;
    }

    await Run(options, profile);
    return 0;
}
catch (Exception ex) when (ex is ArgumentException or FileNotFoundException or InvalidDataException)
{
    Console.Error.WriteLine($"error: {ex.Message}");
    return 2;
}

static async Task Run(Options options, DiurnalProfile profile)
{
    var workload = new MeterWorkload(options, profile);
    var regions = options.Locations / options.LocationsPerRegion;
    Console.WriteLine($"meters={options.Meters} locations={options.Locations} locationsPerRegion={options.LocationsPerRegion} regions={regions} " +
                      $"packSeconds={options.PackSeconds} compressionFactor={options.CompressionFactor:R} profileStart={options.ProfileStart:O} " +
                      $"anomalyShare={options.AnomalyShare:R} anomalyOffsetMin={options.AnomalyOffsetMin} anomalyRegion={options.AnomalyRegion ?? "all"} " +
                      $"anomalyMode={options.AnomalyMode} metadataUpdateShare={options.MetadataUpdateShare:R} metadataUpdateMin={options.MetadataUpdateMin} bootstrap={options.Bootstrap}");

    using var readings = new ProducerBuilder<string, SenMLPack>(new ProducerConfig { BootstrapServers = options.Bootstrap })
        .SetValueSerializer(new AvroSerializer<SenMLPack>()).Build();
    using var metadata = new ProducerBuilder<string, SensorMetadata>(new ProducerConfig { BootstrapServers = options.Bootstrap })
        .SetValueSerializer(new AvroSerializer<SensorMetadata>()).Build();

    var start = DateTimeOffset.UtcNow;
    Console.WriteLine($"LOADDRIVER_START {start:yyyy-MM-ddTHH:mm:ss.fffZ} compressionFactor={options.CompressionFactor:R}");
    long readingProduced = 0, readingDropped = 0, metadataProduced = 0, metadataDropped = 0;
    var metadataUpdatedAt = start.ToUnixTimeMilliseconds();
    foreach (var meter in workload.Meters)
    {
        try
        {
            metadata.Produce("input.sensor-metadata", new Message<string, SensorMetadata> { Key = meter.Id, Value = workload.MetadataFor(meter, metadataUpdatedAt) });
            metadataProduced++;
        }
        catch (ProduceException<string, SensorMetadata> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
        {
            metadataDropped++;
            metadata.Poll(TimeSpan.FromMilliseconds(50));
        }
    }

    var totalDuration = TimeSpan.FromMinutes(options.Minutes);
    var updateInterval = TimeSpan.FromMinutes(options.MetadataUpdateMin);
    var stopwatch = Stopwatch.StartNew();
    var tick = 0L;
    var updateRound = 0L;
    var nextMetadataUpdate = updateInterval;
    while (stopwatch.Elapsed < totalDuration)
    {
        var tickStart = Stopwatch.GetTimestamp();
        var producerTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (var meter in workload.Meters)
        {
            try
            {
                readings.Produce("input.senml-readings", new Message<string, SenMLPack> { Key = meter.Id, Value = workload.PackFor(meter, tick, producerTime) });
                readingProduced++;
            }
            catch (ProduceException<string, SenMLPack> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
            {
                readingDropped++;
                readings.Poll(TimeSpan.FromMilliseconds(50));
            }
        }

        if (stopwatch.Elapsed >= nextMetadataUpdate)
        {
            updateRound++;
            var updatedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var meter in workload.MetadataUpdateSubset(updateRound))
            {
                try
                {
                    metadata.Produce("input.sensor-metadata", new Message<string, SensorMetadata> { Key = meter.Id, Value = workload.MetadataFor(meter, updatedAt) });
                    metadataProduced++;
                }
                catch (ProduceException<string, SensorMetadata> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
                {
                    metadataDropped++;
                    metadata.Poll(TimeSpan.FromMilliseconds(50));
                }
            }
            nextMetadataUpdate += updateInterval;
        }

        tick++;
        var elapsed = TimeSpan.FromSeconds((Stopwatch.GetTimestamp() - tickStart) / (double)Stopwatch.Frequency);
        var sleep = TimeSpan.FromSeconds(options.PackSeconds) - elapsed;
        if (sleep > TimeSpan.Zero) await Task.Delay(sleep);
    }

    readings.Flush(TimeSpan.FromSeconds(30));
    metadata.Flush(TimeSpan.FromSeconds(30));
    var end = DateTimeOffset.UtcNow;
    var achievedPacksPerSecond = readingProduced / Math.Max(stopwatch.Elapsed.TotalSeconds, 0.001);
    var achievedRecordsPerSecond = achievedPacksPerSecond * MeterWorkload.RecordsPerPack;
    Console.WriteLine($"TotalElapsed={stopwatch.Elapsed} readingProduced={readingProduced} readingDropped={readingDropped} metadataProduced={metadataProduced} metadataDropped={metadataDropped}");
    Console.WriteLine($"achievedPacksPerSecond={achievedPacksPerSecond:F2} achievedRecordsPerSecond={achievedRecordsPerSecond:F2}");
    // Achieved rate in records per second, as a LOADDRIVER_<KEY> <value> line that a script can parse.
    // It is the measured rate, not the configured target. It is printed only after a clean end, so a
    // crashed run has no such line.
    Console.WriteLine($"LOADDRIVER_ACHIEVED_RATE {achievedRecordsPerSecond.ToString("F2", System.Globalization.CultureInfo.InvariantCulture)}");
    Console.WriteLine($"LOADDRIVER_END {end:yyyy-MM-ddTHH:mm:ss.fffZ}");
    Console.WriteLine($"LOADDRIVER_DROPPED {readingDropped + metadataDropped}");
    if (readingDropped + metadataDropped > 0)
        Console.Error.WriteLine($"warning: {readingDropped + metadataDropped} record(s) dropped (Local_QueueFull); treat this run as degraded.");
}

static void RunSelfCheck(Options options, DiurnalProfile profile)
{
    const int prefixLength = 12;
    var checkedWorkload = new MeterWorkload(options, profile);
    var sample = checkedWorkload.PackFor(checkedWorkload.Meters[0], 0, 1_700_000_000_000L);
    var expectedNames = new[] { "1-0:1.8.0", "1-0:1.7.0", "1-0:32.7.0", "1-0:31.7.0", "1-0:1.7.0", "1-0:32.7.0", "1-0:31.7.0" };
    var expectedOffsets = new double?[] { null, 0, 0, 0, 30, 30, 30 };
    if (sample.records.Count != MeterWorkload.RecordsPerPack || sample.records[0].bn != sample.meterId + "/" || sample.records[0].bt is null || sample.records[0].bver != 10 || sample.records[0].s is null || sample.records[0].v is null ||
        !sample.records.Select(x => x.n).SequenceEqual(expectedNames) || !sample.records.Select(x => x.t).SequenceEqual(expectedOffsets))
        throw new InvalidOperationException("self-check failed: sample does not match the required seven-record SenML pack shape.");
    var first = SerializePrefix(checkedWorkload, prefixLength);
    var repeated = SerializePrefix(new MeterWorkload(options, profile), prefixLength);
    var changed = SerializePrefix(new MeterWorkload(options with { Seed = options.Seed + 1 }, profile), prefixLength);
    if (!first.SequenceEqual(repeated)) throw new InvalidOperationException("self-check failed: same seed and compression factor produced different pack bytes.");
    if (first.SequenceEqual(changed)) throw new InvalidOperationException("self-check failed: different seed produced the same pack bytes.");
    var meter = checkedWorkload.Meters[0];
    var metadata = checkedWorkload.MetadataFor(meter, 1_700_000_000_000L);
    if (MeterWorkload.Registers.Length != 4 || !MeterWorkload.Registers.Select(x => x.ObisCode).SequenceEqual(expectedNames.Take(4)))
        throw new InvalidOperationException("self-check failed: the four-register OBIS contract is not exactly the required registers.");
    if (metadata.sensorId != meter.Id || metadata.sensorType != "smart-electricity-meter" || metadata.manufacturer != "Synthetic Metering Cooperative" || metadata.unit != "W" || metadata.samplingHz != 1.0 || metadata.calibrationOffset != 0.0 || metadata.firmwareVersion != "1.0.0" || metadata.updatedAt != 1_700_000_000_000L || metadata.locationBlock.locationId != meter.LocationId || metadata.locationBlock.region != meter.RegionId || metadata.locationBlock.locationName.Length == 0 || metadata.locationBlock.facilityType.Length == 0 || metadata.locationBlock.geohash.Length != 7)
        throw new InvalidOperationException("self-check failed: storage-provenance SensorMetadata fields do not match the meter location contract.");
    _ = new AvroSerializer<SensorMetadata>().Serialize(metadata, new SerializationContext(MessageComponentType.Value, "self-check"));
    var anomalyOptions = options with { AnomalyShare = 1.0, AnomalyOffsetMin = 0, AnomalyRegion = "region-03" };
    var anomalyWorkload = new MeterWorkload(anomalyOptions, profile);
    var anomalousMeter = anomalyWorkload.Meters.First(x => x.RegionId == "region-03");
    var ordinaryMeter = anomalyWorkload.Meters.First(x => x.RegionId != "region-03");
    var anomalousPack = anomalyWorkload.PackFor(anomalousMeter, 0, 1_700_000_000_000L);
    var ordinaryPack = anomalyWorkload.PackFor(ordinaryMeter, 0, 1_700_000_000_000L);
    if (anomalousPack.records[0].v != 1_000_000_000.0 || anomalousPack.records[1].v != 50_000.0 || anomalousPack.records[2].v != 400.0 || anomalousPack.records[3].v != 250.0 || anomalousPack.records[4].v != 50_000.0 || ordinaryPack.records[1].v == 50_000.0)
        throw new InvalidOperationException("self-check failed: seeded per-register fixed anomaly values or region confinement is wrong.");
    Console.WriteLine($"SELF_CHECK_PASS packs={prefixLength} seed={options.Seed} compressionFactor={options.CompressionFactor:R} sameSeed=identical differentSeed=differs");
}

static byte[] SerializePrefix(MeterWorkload workload, int count)
{
    var serializer = new AvroSerializer<SenMLPack>();
    using var bytes = new MemoryStream();
    var context = new SerializationContext(MessageComponentType.Value, "self-check");
    var emitted = 0;
    for (var tick = 0L; emitted < count; tick++)
    {
        foreach (var meter in workload.Meters)
        {
            bytes.Write(serializer.Serialize(workload.PackFor(meter, tick, 1_700_000_000_000L + tick), context));
            if (++emitted == count) break;
        }
    }
    return bytes.ToArray();
}
