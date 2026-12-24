namespace PhD.ProvAging.LoadDriver;

using PhD.ProvAging.LoadDriver.AvroModels;

internal sealed class MeterWorkload
{
    internal static readonly Register[] Registers =
    [
        new("1-0:1.8.0", "Wh", "Total active energy import"),
        new("1-0:1.7.0", "W", "Instantaneous active power"),
        new("1-0:32.7.0", "V", "L1 voltage"),
        new("1-0:31.7.0", "A", "L1 current")
    ];
    internal const int RecordsPerPack = 7;

    private readonly Options _options;
    private readonly DiurnalProfile _profile;
    private readonly Meter[] _meters;

    public MeterWorkload(Options options, DiurnalProfile profile)
    {
        _options = options;
        _profile = profile;
        _meters = BuildMeters(options);
    }

    public IReadOnlyList<Meter> Meters => _meters;

    public SenMLPack PackFor(Meter meter, long tickIndex, long producerTimestampMs)
    {
        var elapsedWallSeconds = tickIndex * (double)_options.PackSeconds;
        var meterTime = _options.ProfileStart.AddSeconds(elapsedWallSeconds * _options.CompressionFactor * 1800.0);
        var watts = Math.Max(0.0, _profile.PowerWatts(meter.Index, meterTime) * (1.0 + Jitter(meter.Index, tickIndex, 0, 0.025)));
        var volts = 230.0 + Jitter(meter.Index, tickIndex, 1, 2.0);
        var endMeterTime = meterTime.AddSeconds(30.0 * _options.CompressionFactor * 1800.0);
        var endWatts = Math.Max(0.0, _profile.PowerWatts(meter.Index, endMeterTime) * (1.0 + Jitter(meter.Index, tickIndex, 2, 0.025)));
        var endVolts = 230.0 + Jitter(meter.Index, tickIndex, 3, 2.0);
        var isAnomalyTime = TimeSpan.FromSeconds(elapsedWallSeconds) >= TimeSpan.FromMinutes(_options.AnomalyOffsetMin) && meter.IsAnomalous;
        var anomalyHigh = isAnomalyTime && !(_options.AnomalyMode == "sustained" && tickIndex % 2 != 0);
        if (anomalyHigh)
        {
            // Fixed, register-specific values. They do not depend on any threshold.
            watts = 50_000.0;
            volts = 400.0;
            endWatts = 50_000.0;
            endVolts = 400.0;
        }
        var amps = watts / volts;
        var endAmps = endWatts / endVolts;
        var energyWh = meter.InitialEnergyWh + (watts * elapsedWallSeconds / 3600.0);
        if (anomalyHigh)
        {
            energyWh = 1_000_000_000.0;
            amps = 250.0;
            endAmps = 250.0;
        }
        var bt = meterTime.ToUnixTimeSeconds();
        return new SenMLPack
        {
            meterId = meter.Id,
            packTimestamp = producerTimestampMs,
            records =
            [
                new SenMLRecord { bn = meter.Id + "/", bt = bt, bver = 10, n = Registers[0].ObisCode, u = Registers[0].Unit, v = energyWh, s = energyWh },
                new SenMLRecord { n = Registers[1].ObisCode, u = Registers[1].Unit, v = watts, t = 0.0 },
                new SenMLRecord { n = Registers[2].ObisCode, u = Registers[2].Unit, v = volts, t = 0.0 },
                new SenMLRecord { n = Registers[3].ObisCode, u = Registers[3].Unit, v = amps, t = 0.0 },
                new SenMLRecord { n = Registers[1].ObisCode, u = Registers[1].Unit, v = endWatts, t = 30.0 },
                new SenMLRecord { n = Registers[2].ObisCode, u = Registers[2].Unit, v = endVolts, t = 30.0 },
                new SenMLRecord { n = Registers[3].ObisCode, u = Registers[3].Unit, v = endAmps, t = 30.0 }
            ]
        };
    }

    public SensorMetadata MetadataFor(Meter meter, long updatedAt) => new()
    {
        sensorId = meter.Id,
        sensorType = "smart-electricity-meter",
        manufacturer = "Synthetic Metering Cooperative",
        unit = "W",
        samplingHz = 1.0,
        calibrationOffset = 0.0,
        firmwareVersion = "1.0.0",
        updatedAt = updatedAt,
        locationBlock = LocationBlockFor(meter)
    };

    private static LocationBlock LocationBlockFor(Meter meter)
    {
        const string geohashAlphabet = "0123456789bcdefghjkmnpqrstuvwxyz";
        var locationIndex = int.Parse(meter.LocationId["location-".Length..], System.Globalization.CultureInfo.InvariantCulture);
        var regionIndex = int.Parse(meter.RegionId["region-".Length..], System.Globalization.CultureInfo.InvariantCulture);
        var mixed = Mix((ulong)locationIndex, (ulong)regionIndex, 73);
        var geohash = new char[7];
        geohash[0] = 'u'; // Ukrainian/central-European geohash prefix; remaining cells distinguish synthetic sites.
        for (var i = 1; i < geohash.Length; i++)
        {
            geohash[i] = geohashAlphabet[(int)(mixed & 31)];
            mixed >>= 5;
        }
        return new LocationBlock
        {
            locationId = meter.LocationId,
            locationName = $"Smart-metering site {locationIndex:000}",
            region = meter.RegionId,
            facilityType = "residential-metering",
            geohash = new string(geohash)
        };
    }

    public IEnumerable<Meter> MetadataUpdateSubset(long updateRound) => _meters
        .OrderBy(m => Mix((ulong)_options.Seed, (ulong)m.Index, (ulong)updateRound))
        .Take((int)Math.Floor(_meters.Length * _options.MetadataUpdateShare));

    private static Meter[] BuildMeters(Options o)
    {
        var regions = o.Locations / o.LocationsPerRegion;
        var candidates = Enumerable.Range(0, o.Meters)
            .Where(i => o.AnomalyRegion is null || $"region-{i % regions:00}" == o.AnomalyRegion)
            .OrderBy(i => Mix((ulong)o.Seed, (ulong)i, 41))
            .ToArray();
        var anomalyCount = (int)Math.Floor(candidates.Length * o.AnomalyShare);
        var anomalyIndices = candidates.Take(anomalyCount).ToHashSet();
        return Enumerable.Range(0, o.Meters).Select(i =>
        {
            var regionIndex = i % regions;
            var locationIndex = regionIndex * o.LocationsPerRegion + ((i / regions) % o.LocationsPerRegion);
            var mac = (Mix((ulong)o.Seed, (ulong)i, 17) & 0xFFFFFFFFFFFFUL).ToString("X12");
            return new Meter(i, $"urn:dev:mac:{mac}", $"location-{locationIndex:000}", $"region-{regionIndex:00}", anomalyIndices.Contains(i), 1_000_000 + (Mix((ulong)o.Seed, (ulong)i, 19) % 500_000));
        }).ToArray();
    }

    private double Jitter(int meter, long tick, ulong channel, double amplitude) => (Mix((ulong)_options.Seed, (ulong)meter, unchecked((ulong)tick) ^ channel) / (double)ulong.MaxValue * 2.0 - 1.0) * amplitude;

    internal static ulong Mix(ulong a, ulong b, ulong c)
    {
        ulong x = a + 0x9E3779B97F4A7C15UL + (b << 6) + (b >> 2) + c;
        x ^= x >> 30; x *= 0xBF58476D1CE4E5B9UL; x ^= x >> 27; x *= 0x94D049BB133111EBUL; return x ^ (x >> 31);
    }
}

internal sealed record Register(string ObisCode, string Unit, string ObservedProperty);
internal sealed record Meter(int Index, string Id, string LocationId, string RegionId, bool IsAnomalous, ulong InitialEnergyWh);
