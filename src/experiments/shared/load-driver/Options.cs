namespace PhD.ProvAging.LoadDriver;

using System.Globalization;

internal sealed record Options(
    int Meters,
    int Locations,
    int LocationsPerRegion,
    int Minutes,
    int PackSeconds,
    double CompressionFactor,
    DateTimeOffset ProfileStart,
    int Seed,
    double AnomalyShare,
    int AnomalyOffsetMin,
    string? AnomalyRegion,
    string AnomalyMode,
    double MetadataUpdateShare,
    int MetadataUpdateMin,
    string Bootstrap,
    string? ProfilePath,
    bool SelfCheck)
{
    public static Options Parse(string[] args)
    {
        var values = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < args.Length; i += 2)
        {
            if (args[i] is "--self-check")
            {
                values["self-check"] = "true";
                i--;
                continue;
            }
            if (i + 1 >= args.Length || !args[i].StartsWith("--", StringComparison.Ordinal))
                throw new ArgumentException($"Expected --name value pairs; got '{args[i]}'.");
            values[args[i][2..]] = args[i + 1];
        }

        string Get(string key, string fallback) => values.TryGetValue(key, out var value) ? value : fallback;
        if (!values.TryGetValue("compression-factor", out var factorText))
            throw new ArgumentException("--compression-factor is required. It has no default, because the experiment plan fixes it.");

        var options = new Options(
            Meters: int.Parse(Get("meters", "5000"), CultureInfo.InvariantCulture),
            Locations: int.Parse(Get("locations", "100"), CultureInfo.InvariantCulture),
            LocationsPerRegion: int.Parse(Get("locations-per-region", "10"), CultureInfo.InvariantCulture),
            Minutes: int.Parse(Get("minutes", "3"), CultureInfo.InvariantCulture),
            PackSeconds: int.Parse(Get("pack-seconds", "30"), CultureInfo.InvariantCulture),
            CompressionFactor: double.Parse(factorText, CultureInfo.InvariantCulture),
            ProfileStart: DateTimeOffset.Parse(Get("profile-start", "2013-01-01T00:00:00Z"), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal),
            Seed: int.Parse(Get("seed", "12345"), CultureInfo.InvariantCulture),
            AnomalyShare: double.Parse(Get("anomaly-share", "0.0"), CultureInfo.InvariantCulture),
            AnomalyOffsetMin: int.Parse(Get("anomaly-offset-min", "1"), CultureInfo.InvariantCulture),
            AnomalyRegion: values.GetValueOrDefault("anomaly-region"),
            AnomalyMode: Get("anomaly-mode", "edge"),
            MetadataUpdateShare: double.Parse(Get("metadata-update-share", "0.05"), CultureInfo.InvariantCulture),
            MetadataUpdateMin: int.Parse(Get("metadata-update-min", "5"), CultureInfo.InvariantCulture),
            Bootstrap: Get("bootstrap", "localhost:9092"),
            ProfilePath: values.GetValueOrDefault("profile"),
            SelfCheck: values.ContainsKey("self-check"));
        options.Validate();
        return options;
    }

    private void Validate()
    {
        if (Meters <= 0 || Locations <= 0 || LocationsPerRegion <= 0 || Minutes <= 0 || PackSeconds <= 0 || CompressionFactor <= 0)
            throw new ArgumentException("--meters, --locations, --locations-per-region, --minutes, --pack-seconds, and --compression-factor must be positive.");
        if (Locations % LocationsPerRegion != 0)
            throw new ArgumentException("--locations must be divisible by --locations-per-region to retain an even region hierarchy.");
        if (Meters % (Locations / LocationsPerRegion) != 0)
            throw new ArgumentException("--meters must divide evenly across regions.");
        if (AnomalyShare is < 0 or > 1 || MetadataUpdateShare is < 0 or > 1)
            throw new ArgumentException("--anomaly-share and --metadata-update-share must be in [0, 1].");
        if (AnomalyMode is not ("edge" or "sustained"))
            throw new ArgumentException("--anomaly-mode must be edge or sustained.");
        if (AnomalyRegion is not null && !System.Text.RegularExpressions.Regex.IsMatch(AnomalyRegion, "^region-[0-9]{2}$"))
            throw new ArgumentException("--anomaly-region must be a region id such as region-03.");
    }
}
