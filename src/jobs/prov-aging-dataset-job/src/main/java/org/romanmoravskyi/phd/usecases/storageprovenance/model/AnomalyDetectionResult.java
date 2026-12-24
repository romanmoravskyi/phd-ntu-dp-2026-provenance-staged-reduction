package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.Getter;
import lombok.Setter;
import org.romanmoravskyi.phd.provenance.tuple.BaseTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.provenance.tuple.UrdTupleType;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorReadingAnomalyAccumulator;

/**
 * Result of one window. Its provenance node is a {@link GraphUrdData} (created in {@link #initUrd}), so
 * the graph-aware strategy can set {@code kind}, {@code depth}, {@code fanIn}, {@code parentRefs} and
 * {@code sharedSubgraphId} on it.
 */
@Getter
@Setter
public class AnomalyDetectionResult extends BaseTuple implements UrdTuple {

    private double average;
    private double min;
    private double max;
    private boolean anomalyDetected;
    private long minTimestamp;
    private long maxTimestamp;
    private String alertId;
    private GraphUrdData urdData;

    public AnomalyDetectionResult() {
        super();
    }

    public AnomalyDetectionResult(SensorReadingAnomalyAccumulator accumulator) {
        super(accumulator.getMaxTimestamp(), accumulator.getStimulus(), accumulator.getKey(), accumulator.getProvenanceLevel());

        this.average = accumulator.getAverage();
        this.min = accumulator.getMin();
        this.max = accumulator.getMax();
        this.anomalyDetected = accumulator.isAnomalyDetected();
        this.minTimestamp = accumulator.getMinTimestamp();
        this.maxTimestamp = accumulator.getMaxTimestamp();
        this.provenanceLevel = accumulator.getProvenanceLevel();
        this.alertId = null;
    }

    @Override
    public void initUrd(UrdTupleType tupleType) {
        urdData = new GraphUrdData();
        urdData.init(tupleType);
    }
}
