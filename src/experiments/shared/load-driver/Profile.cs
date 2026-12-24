namespace PhD.ProvAging.LoadDriver;

using System.Globalization;

internal sealed class DiurnalProfile
{
    private readonly Dictionary<(int profile, string dayType, int halfHour), double> _curves;
    private readonly double[] _scales;

    private DiurnalProfile(Dictionary<(int, string, int), double> curves, double[] scales)
    {
        _curves = curves;
        _scales = scales;
    }

    public static DiurnalProfile Load(string? requestedPath)
    {
        var path = requestedPath ?? Path.Combine(AppContext.BaseDirectory, "profiles", "lcl-diurnal.csv");
        if (!File.Exists(path)) throw new FileNotFoundException("The committed profile CSV was not found. Pass --profile <path>.", path);
        var curves = new Dictionary<(int, string, int), double>();
        var scales = new List<double>();
        foreach (var line in File.ReadLines(path))
        {
            if (string.IsNullOrWhiteSpace(line) || line.StartsWith('#') || line.StartsWith("recordType", StringComparison.Ordinal)) continue;
            var fields = line.Split(',');
            if (fields.Length != 5) throw new InvalidDataException($"Malformed profile row: {line}");
            var profile = int.Parse(fields[1], CultureInfo.InvariantCulture);
            var slot = int.Parse(fields[3], CultureInfo.InvariantCulture);
            var value = double.Parse(fields[4], CultureInfo.InvariantCulture);
            if (fields[0] == "curve") curves[(profile, fields[2], slot)] = value;
            else if (fields[0] == "scale") scales.Add(value);
            else throw new InvalidDataException($"Unknown profile record type '{fields[0]}'.");
        }
        if (curves.Count == 0 || scales.Count == 0) throw new InvalidDataException("Profile CSV requires curve and scale rows.");
        return new DiurnalProfile(curves, scales.ToArray());
    }

    public double PowerWatts(int meterIndex, DateTimeOffset meterTime)
    {
        var profile = _curves.Keys.Min(x => x.profile) + (meterIndex % (_curves.Keys.Max(x => x.profile) - _curves.Keys.Min(x => x.profile) + 1));
        var dayType = meterTime.DayOfWeek is DayOfWeek.Saturday or DayOfWeek.Sunday ? "weekend" : "weekday";
        var slot = meterTime.Hour * 2 + meterTime.Minute / 30;
        if (!_curves.TryGetValue((profile, dayType, slot), out var kWh))
            throw new InvalidDataException($"No curve for profile={profile}, dayType={dayType}, halfHour={slot}.");
        return kWh * 2000.0 * _scales[meterIndex % _scales.Length]; // kWh per 30 min -> W
    }
}
