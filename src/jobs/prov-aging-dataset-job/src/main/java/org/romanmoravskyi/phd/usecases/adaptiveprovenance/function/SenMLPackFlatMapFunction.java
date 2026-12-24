package org.romanmoravskyi.phd.usecases.adaptiveprovenance.function;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.SenMLPack;
import org.romanmoravskyi.phd.common.model.SenMLRecord;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Unpacks one RFC 8428 {@link SenMLPack} into the pipeline's {@link SensorReading} tuples.
 *
 * <h2>Mapping</h2>
 * <table>
 *   <tr><th>{@code SensorReading} field</th><th>SenML source</th><th>Note</th></tr>
 *   <tr><td>{@code key} (the pipeline's {@code sensorId})</td><td>{@code pack.meterId}</td>
 *       <td>One meter is one sensor. The metadata join uses the same key.</td></tr>
 *   <tr><td>{@code timestamp}</td><td>{@code pack.packTimestamp + round(record.t * 1000)}, or
 *       {@code (record.bt + record.t) * 1000} under {@code source.senml.timestamp.source=senml}</td>
 *       <td>See "Timestamps" below.</td></tr>
 *   <tr><td>{@code stimulus}</td><td>{@code System.currentTimeMillis()}</td>
 *       <td>Arrival time in this function.</td></tr>
 *   <tr><td>{@code value}</td><td>{@code record.v}, or {@code record.s} when {@code v} is absent</td>
 *       <td>Both are Avro {@code double}; nothing is narrowed here.</td></tr>
 * </table>
 *
 * <h2>Register selection</h2>
 *
 * <p>A pack carries several electricity registers of one meter: cumulative energy in Wh (order 10^6),
 * instantaneous power in W (order 10^2 to 10^4), voltage near 230 V and current in A. The anomaly rule
 * of the window accumulator is {@code |value - runningAverage| > 5.0} over one keyed stream. One running
 * average over registers of such different size would make the rule meaningless. So this function emits
 * a reading only for the OBIS codes named in {@code source.senml.obis.codes}. The default is
 * {@code 1-0:1.7.0}, instantaneous active power in W. A pack of the load generator holds two such
 * records (offsets 0 s and 30 s), so one pack gives two readings. Set the key to a comma-separated list
 * to select more registers, or to {@code *} to emit every record.
 *
 * <h2>Timestamps</h2>
 *
 * <p>{@code source.senml.timestamp.source} selects the clock of the reading:
 * <ul>
 *   <li>{@code pack} (default): the producer's wall clock, {@code packTimestamp + round(t * 1000)}. The
 *       dataset then carries the dates of the day it was generated.</li>
 *   <li>{@code senml}: the base time of the pack, {@code (bt + t) * 1000}. The load generator starts
 *       {@code bt} in 2013, so the dataset then carries 2013 dates.</li>
 * </ul>
 *
 * <p>Precision: {@code bt} is a {@code long} of seconds, so {@code bt * 1000} is exact. {@code t} is a
 * {@code double} of seconds and is converted with {@code Math.round(t * 1000)}, which drops anything
 * below a millisecond. The load generator emits only {@code t} = 0 and {@code t} = 30, so the
 * conversion is exact for its packs.
 *
 * <p>By RFC 8428 the base fields ({@code bn}, {@code bt}, {@code bver}) are on the first record of the
 * pack only. The base time is read once per pack and applied to every record in it.
 */
public class SenMLPackFlatMapFunction extends RichFlatMapFunction<SenMLPack, SensorReading> {

    /** Sentinel for {@code source.senml.obis.codes}: emit a reading for every record in the pack. */
    public static final String ALL_CODES = "*";

    private final Set<String> obisCodes;
    private final boolean allCodes;
    private final boolean useSenMLBaseTime;

    private transient Counter recordsAccepted;
    private transient Counter recordsSkippedByCode;
    private transient Counter recordsSkippedNoValue;

    public SenMLPackFlatMapFunction(ParameterTool parameters) {
        String codes = parameters.get("source.senml.obis.codes", "1-0:1.7.0").trim();
        this.allCodes = ALL_CODES.equals(codes);
        this.obisCodes = new LinkedHashSet<>();
        if (!allCodes) {
            Arrays.stream(codes.split(","))
                    .map(String::trim)
                    .filter(code -> !code.isEmpty())
                    .forEach(obisCodes::add);
            if (obisCodes.isEmpty()) {
                throw new IllegalArgumentException(
                        "source.senml.obis.codes resolved to an empty set. Give a comma-separated list of "
                                + "OBIS codes (e.g. 1-0:1.7.0), or '" + ALL_CODES + "' to emit every record.");
            }
        }

        String timestampSource = parameters.get("source.senml.timestamp.source", "pack").trim();
        this.useSenMLBaseTime = switch (timestampSource) {
            case "pack" -> false;
            case "senml" -> true;
            default -> throw new IllegalArgumentException(
                    "Unknown source.senml.timestamp.source '" + timestampSource + "' (expected: pack | senml)");
        };
    }

    @Override
    public void open(Configuration parameters) {
        recordsAccepted = getRuntimeContext().getMetricGroup().counter("senmlRecordsAccepted");
        recordsSkippedByCode = getRuntimeContext().getMetricGroup().counter("senmlRecordsSkippedByCode");
        recordsSkippedNoValue = getRuntimeContext().getMetricGroup().counter("senmlRecordsSkippedNoValue");
    }

    @Override
    public void flatMap(SenMLPack pack, Collector<SensorReading> out) {
        if (pack == null || pack.getRecords() == null || pack.getRecords().isEmpty()) {
            return;
        }

        final String sensorId = pack.getMeterId();
        // RFC 8428: the base fields ride the first record of the pack and apply to all of it.
        final Long baseTimeSeconds = pack.getRecords().get(0).getBt();

        for (SenMLRecord record : pack.getRecords()) {
            if (!allCodes && (record.getN() == null || !obisCodes.contains(record.getN()))) {
                recordsSkippedByCode.inc();
                continue;
            }

            // v is the instantaneous value; s is the cumulative sum register. A record with neither has no
            // reading to give, so it is skipped. A zero in its place would enter the running average and
            // change the anomaly decision.
            Double value = record.getV() != null ? record.getV() : record.getS();
            if (value == null) {
                recordsSkippedNoValue.inc();
                continue;
            }

            long timestamp = resolveTimestamp(pack, record, baseTimeSeconds);
            out.collect(new SensorReading(sensorId, timestamp, System.currentTimeMillis(), value));
            recordsAccepted.inc();
        }
    }

    private long resolveTimestamp(SenMLPack pack, SenMLRecord record, Long baseTimeSeconds) {
        double offsetSeconds = record.getT() != null ? record.getT() : 0.0;
        long offsetMillis = Math.round(offsetSeconds * 1000.0);

        if (useSenMLBaseTime && baseTimeSeconds != null) {
            return baseTimeSeconds * 1000L + offsetMillis;
        }
        // Default, and the fallback when a pack arrives with no base time at all.
        return pack.getPackTimestamp() + offsetMillis;
    }
}
