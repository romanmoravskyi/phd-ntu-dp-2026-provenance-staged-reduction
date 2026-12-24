package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;

import java.io.Serializable;
import java.util.List;

/**
 * Provenance record of one anomalous window, on its way to the sink.
 *
 * <p>Every field is explicit and not transient, so nothing is lost when the record is serialized between
 * operators. {@code UrdData.aggregateListProvenance} is transient, so
 * {@code AnomalyDetectionResultProcessFunction} copies what is needed from the {@link GraphUrdData} of the
 * aggregate into the fields below.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class GraphProvenanceLog implements Serializable {

    private String alertId;
    private String sensorId;
    private long timestamp;

    private long minTimestamp;
    private long maxTimestamp;

    private ProvenanceLevel provenanceLevel;

    private List<Long> parentRefs;
    private String sharedSubgraphId;
    private GraphTupleKind kind;
    private int depth;
    private int fanIn;
    private int tupleCount;

    /**
     * Storage hint taken from the {@link EnrichedSensorReading}s of this window. The router uses it only
     * when {@code provenanceLevel} is absent.
     */
    private StorageHint storageHint;

    /** DETAILED payload: minimal per-reading lineage copied out of the transient window list. */
    private List<ReadingRef> detailedProvenance;

    /**
     * DETAILED payload: the shared location and metadata block of this window's sensor. It is
     * {@code null} when metadata had not arrived yet and at SUMMARY. The router writes it as a separate
     * document with {@code _id = sharedSubgraphId} (deduplication on) or embeds it (deduplication off).
     * {@code sharedSubgraphId} is always the hash of this block.
     */
    private JoinedMetadata joinedMetadata;

    /** SUMMARY payload: tuple count only. */
    private SummaryProvenance summaryProvenance;

    /** Lightweight, self-contained copy of one contributing reading (no {@link GraphUrdData} dragged along). */
    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @ToString
    public static class ReadingRef implements Serializable {
        private long uid;
        private long timestamp;
        private double value;
    }
}
