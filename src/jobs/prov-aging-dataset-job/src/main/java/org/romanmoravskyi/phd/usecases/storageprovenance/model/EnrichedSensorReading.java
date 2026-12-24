package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;

/**
 * Output of the join of readings and metadata. It carries the business fields of the reading (key,
 * timestamp, stimulus, provenance level and {@code value}), the joined metadata snapshot (or
 * {@code null} while {@code metadataPending}) and its provenance graph node.
 *
 * <p>It does not extend {@code SensorReading}, because the provenance field must have the concrete type
 * {@link GraphUrdData}. Flink serializes this class as a POJO and the field {@code urdData} with Kryo.
 *
 * <p>The join never changes {@code value}. When metadata is late, the reading is emitted at once with
 * {@code metadataPending=true}. The window result is the same with and without metadata.
 */
@Getter
@Setter
public class EnrichedSensorReading extends BaseTuple implements UrdTuple {

    private double value;

    /** {@code true} when no metadata had arrived yet (fanIn=1, no shared block). */
    private boolean metadataPending;

    /** Joined metadata snapshot (shared by reference across a sensor's readings); {@code null} when pending. */
    private JoinedMetadata joinedMetadata;

    /**
     * Storage hint derived from the level and set by {@code StorageProvenanceControlFunction}. The storage
     * router uses it only when {@code provenanceLevel} is absent.
     */
    private StorageHint storageHint;

    /** Concrete type; the getter implements {@link UrdTuple#getUrdData()}. */
    private GraphUrdData urdData;

    public EnrichedSensorReading() {
        super();
    }

    public EnrichedSensorReading(String sensorId, long timestamp, long stimulus, double value, ProvenanceLevel provenanceLevel) {
        super(timestamp, stimulus, sensorId, provenanceLevel);
        this.value = value;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new GraphUrdData();
        urdData.init(tupleType);
    }
}
