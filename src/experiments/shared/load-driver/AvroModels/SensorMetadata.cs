// Hand-written ISpecificRecord models mirror the storage-provenance Java .avsc contracts.
// The schema JSON and field order are wire contracts: keep them aligned with src/jobs/.../src/main/avro.
namespace PhD.ProvAging.LoadDriver.AvroModels;

using Avro;
using Avro.Specific;

public sealed class LocationBlock : ISpecificRecord
{
    public static readonly Schema _SCHEMA = Schema.Parse("""
        {"type":"record","name":"LocationBlock","namespace":"org.romanmoravskyi.phd.usecases.storageprovenance.model","fields":[{"name":"locationId","type":"string"},{"name":"locationName","type":"string"},{"name":"region","type":"string"},{"name":"facilityType","type":"string"},{"name":"geohash","type":"string"}]}
        """);

    public string locationId { get; set; } = string.Empty;
    public string locationName { get; set; } = string.Empty;
    public string region { get; set; } = string.Empty;
    public string facilityType { get; set; } = string.Empty;
    public string geohash { get; set; } = string.Empty;
    public Schema Schema => _SCHEMA;
    public object Get(int fieldPos) => fieldPos switch
    {
        0 => locationId, 1 => locationName, 2 => region, 3 => facilityType, 4 => geohash,
        _ => throw new AvroRuntimeException($"Bad index {fieldPos} in Get()")
    };
    public void Put(int fieldPos, object value)
    {
        switch (fieldPos)
        {
            case 0: locationId = (string)value; break;
            case 1: locationName = (string)value; break;
            case 2: region = (string)value; break;
            case 3: facilityType = (string)value; break;
            case 4: geohash = (string)value; break;
            default: throw new AvroRuntimeException($"Bad index {fieldPos} in Put()");
        }
    }
}

public sealed class SensorMetadata : ISpecificRecord
{
    public static readonly Schema _SCHEMA = Schema.Parse("""
        {"type":"record","name":"SensorMetadata","namespace":"org.romanmoravskyi.phd.usecases.storageprovenance.model","fields":[{"name":"sensorId","type":"string"},{"name":"sensorType","type":"string"},{"name":"manufacturer","type":"string"},{"name":"unit","type":"string"},{"name":"samplingHz","type":"double"},{"name":"calibrationOffset","type":"double"},{"name":"firmwareVersion","type":"string"},{"name":"updatedAt","type":"long"},{"name":"locationBlock","type":{"type":"record","name":"LocationBlock","fields":[{"name":"locationId","type":"string"},{"name":"locationName","type":"string"},{"name":"region","type":"string"},{"name":"facilityType","type":"string"},{"name":"geohash","type":"string"}]}}]}
        """);

    public string sensorId { get; set; } = string.Empty;
    public string sensorType { get; set; } = string.Empty;
    public string manufacturer { get; set; } = string.Empty;
    public string unit { get; set; } = string.Empty;
    public double samplingHz { get; set; }
    public double calibrationOffset { get; set; }
    public string firmwareVersion { get; set; } = string.Empty;
    public long updatedAt { get; set; }
    public LocationBlock locationBlock { get; set; } = new();
    public Schema Schema => _SCHEMA;
    public object Get(int fieldPos) => fieldPos switch
    {
        0 => sensorId, 1 => sensorType, 2 => manufacturer, 3 => unit, 4 => samplingHz,
        5 => calibrationOffset, 6 => firmwareVersion, 7 => updatedAt, 8 => locationBlock,
        _ => throw new AvroRuntimeException($"Bad index {fieldPos} in Get()")
    };
    public void Put(int fieldPos, object value)
    {
        switch (fieldPos)
        {
            case 0: sensorId = (string)value; break;
            case 1: sensorType = (string)value; break;
            case 2: manufacturer = (string)value; break;
            case 3: unit = (string)value; break;
            case 4: samplingHz = (double)value; break;
            case 5: calibrationOffset = (double)value; break;
            case 6: firmwareVersion = (string)value; break;
            case 7: updatedAt = (long)value; break;
            case 8: locationBlock = (LocationBlock)value; break;
            default: throw new AvroRuntimeException($"Bad index {fieldPos} in Put()");
        }
    }
}