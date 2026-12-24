package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphTupleKind;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.LocationBlock;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/**
 * Joins the readings stream with the slowly changing sensor metadata. It is not a window join:
 * {@code ValueState} keeps the latest metadata snapshot of each {@code sensorId}, and a reading is joined
 * with the snapshot that is there at that moment.
 *
 * <p>SHA-256 is computed once per metadata update in {@link #processElement2}, over the canonical Avro
 * binary encoding, and never per reading. Two hashes are stored in the {@link JoinedMetadata} snapshot:
 * <ul>
 *   <li>the hash of the whole metadata record. Its first 8 bytes (big-endian) are the numeric UID of the
 *       metadata parent, the full 64 hex characters identify the metadata version;</li>
 *   <li>the hash of the <b>shared block</b>. Its 64 hex characters are the {@code sharedSubgraphId}, the key
 *       of the shared metadata document. {@link #sharedBlockBytes} defines what it covers.</li>
 * </ul>
 *
 * <p><b>What the shared-block hash covers.</b> The hash must cover every field of the stored shared
 * document. Otherwise a changed field would not lead to a new document, and the old value would stay.
 * <ul>
 *   <li>{@code firmwareVersion} and {@code updatedAt} are in the hash. The load generator updates a subset
 *       of meters with one common timestamp, so these values are shared by many sensors. Each metadata
 *       version of a location gets its own shared document.</li>
 *   <li>{@code metadataUid} is not in the hash and not in the shared block. It is the digest of the whole
 *       {@link SensorMetadata} record with {@code sensorId}, so it is different for every sensor. In the
 *       hash it would give every sensor its own "shared" document. It is kept in {@code parentRefs} of
 *       every joined node.</li>
 * </ul>
 * {@code updatedAt} can be in the hash only because the generator uses one timestamp for a whole batch of
 * updates. With a new timestamp in every metadata message no block would be shared.
 *
 * <p>Readings are never buffered. If no metadata has arrived, the reading is emitted at once with
 * {@code metadataPending=true} (parents = [readingUid], fanIn = 1, no shared block). With metadata the
 * parents are [readingUid, metadataUid], {@code kind = JOIN} and {@code fanIn = 2}.
 *
 * <p>The join node has its own {@code uid}, different from {@code readingUid}. {@code readingUid} names the
 * raw reading (depth 0), which is a parent of this node, so with the same id the node would be its own
 * parent. {@link #joinNodeUid} derives the id.
 */
public class SensorReadingMetadataJoinFunction
        extends KeyedCoProcessFunction<String, SensorReading, SensorMetadata, EnrichedSensorReading> {

    private transient ValueState<JoinedMetadata> metadataState;
    private transient MessageDigest digest;

    @Override
    public void open(Configuration parameters) throws NoSuchAlgorithmException {
        metadataState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("latestMetadata", JoinedMetadata.class));
        digest = MessageDigest.getInstance("SHA-256");
    }

    @Override
    public void processElement1(SensorReading reading, Context ctx, Collector<EnrichedSensorReading> out) throws Exception {
        long readingUid = readingUid(reading);
        JoinedMetadata metadata = metadataState.value();

        EnrichedSensorReading enriched = new EnrichedSensorReading(
                reading.getKey(),
                reading.getTimestamp(),
                reading.getStimulus(),
                reading.getValue(),
                reading.getProvenanceLevel());

        GraphUrdData graph = new GraphUrdData();
        graph.init(UrdTupleType.JOIN);
        graph.setUid(joinNodeUid(readingUid));
        graph.setKind(GraphTupleKind.JOIN);

        List<Long> parents = new ArrayList<>(2);
        parents.add(readingUid);

        if (metadata == null) {
            // No metadata yet: emit a placeholder at once, so the reading is not delayed.
            enriched.setMetadataPending(true);
            graph.setGraphMetadata(new ProvenanceGraphMeta(null, 1, 1));
        } else {
            enriched.setMetadataPending(false);
            enriched.setJoinedMetadata(metadata);
            parents.add(metadata.getMetadataUid());
            graph.setGraphMetadata(new ProvenanceGraphMeta(metadata.getSharedSubgraphId(), 1, 2));
        }

        graph.setParentRefs(parents);
        enriched.setUrdData(graph);
        out.collect(enriched);
    }

    @Override
    public void processElement2(SensorMetadata metadata, Context ctx, Collector<EnrichedSensorReading> out) throws Exception {
        // Slowly-changing dimension: update state only. Compute both content hashes exactly once here.
        LocationBlock locationBlock = metadata.getLocationBlock();

        byte[] metadataDigest = sha256(avroBinary(metadata));
        byte[] sharedBlockDigest = sha256(sharedBlockBytes(
                locationBlock, metadata.getFirmwareVersion(), metadata.getUpdatedAt()));

        long metadataUid = ByteBuffer.wrap(metadataDigest, 0, Long.BYTES).getLong(); // big-endian
        String metadataHashHex = toHex(metadataDigest);
        String sharedSubgraphId = toHex(sharedBlockDigest);

        JoinedMetadata snapshot = new JoinedMetadata(
                metadataUid,
                metadataHashHex,
                sharedSubgraphId,
                metadata.getSensorType(),
                metadata.getManufacturer(),
                metadata.getFirmwareVersion(),
                metadata.getUpdatedAt(),
                locationBlock.getLocationId(),
                locationBlock.getLocationName(),
                locationBlock.getRegion(),
                locationBlock.getFacilityType(),
                locationBlock.getGeohash());

        metadataState.update(snapshot);
    }

    /**
     * Cheap, deterministic id of a reading. It is not cryptographic: it only names a graph node, and it
     * is computed for every reading, where SHA-256 would be too expensive.
     */
    private static long readingUid(SensorReading reading) {
        long h = 1125899906842597L;
        h = 31 * h + (reading.getKey() == null ? 0 : reading.getKey().hashCode());
        h = 31 * h + reading.getTimestamp();
        h = 31 * h + Double.doubleToLongBits(reading.getValue());
        return h;
    }

    /**
     * Id of the join output, derived from {@code readingUid} but never equal to it. The class Javadoc
     * explains why the two must differ.
     */
    private static long joinNodeUid(long readingUid) {
        return readingUid ^ 0x9E3779B97F4A7C15L; // golden-ratio mix, cheap and collision-safe in practice
    }

    private byte[] sha256(byte[] input) {
        digest.reset();
        return digest.digest(input);
    }

    /**
     * Canonical byte encoding of the <b>shared</b> block, the content that {@code sharedSubgraphId}
     * identifies. It must cover every field of the stored shared document (see the class Javadoc).
     *
     * <p>Layout: the canonical Avro binary of the {@code locationBlock}, then a 4-byte big-endian length and
     * the UTF-8 {@code firmwareVersion}, then the 8-byte big-endian {@code updatedAt}. Without the length,
     * two different pairs of {@code firmwareVersion} and {@code updatedAt} could give the same bytes. The
     * Avro encoding has its own length prefixes and a fixed field order, so the whole encoding is
     * unambiguous.
     *
     * <p>Called once per metadata update, never per reading.
     */
    private static byte[] sharedBlockBytes(LocationBlock block, String firmwareVersion, Long updatedAt)
            throws IOException {
        byte[] blockBytes = avroBinary(block);
        byte[] firmware = firmwareVersion == null
                ? new byte[0]
                : firmwareVersion.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(blockBytes.length + Integer.BYTES + firmware.length + Long.BYTES)
                .put(blockBytes)
                .putInt(firmware.length)
                .put(firmware)
                .putLong(updatedAt == null ? 0L : updatedAt)
                .array();
    }

    private static byte[] avroBinary(SpecificRecord record) throws IOException {
        SpecificDatumWriter<SpecificRecord> writer = new SpecificDatumWriter<>(record.getSchema());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        writer.write(record, encoder);
        encoder.flush();
        return out.toByteArray();
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
