package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.SummaryProvenance;
import org.romanmoravskyi.phd.provenance.tuple.UrdTuple;
import org.romanmoravskyi.phd.usecases.storageprovenance.job.OutputTags;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * Emits for each window the aggregated result (main output) and, when the window is anomalous, an
 * {@link AnomalyAlert} (Kafka side output) and a {@link GraphProvenanceLog} (provenance side output).
 * The alert is emitted at every provenance level. The provenance log is emitted only at DETAILED and
 * SUMMARY: at NONE nothing is captured, so nothing is stored.
 *
 * <p>The detailed lineage of the aggregate is held in the transient field
 * {@code aggregateListProvenance}, which is lost when the record is serialized. It is available here
 * because the window and this function run in one operator chain. Everything the sink needs is
 * copied here into non-transient fields of {@link GraphProvenanceLog}.
 */
public class AnomalyDetectionResultProcessFunction extends ProcessFunction<AnomalyDetectionResult, AnomalyDetectionResult> {

    private transient Counter anomalyCounter;

    @Override
    public void open(Configuration parameters) {
        anomalyCounter = getRuntimeContext().getMetricGroup().counter("anomalyCount");
    }

    @Override
    public void processElement(AnomalyDetectionResult value, Context ctx, Collector<AnomalyDetectionResult> out) {
        long currentTimestamp = System.currentTimeMillis();

        if (value.isAnomalyDetected()) {
            anomalyCounter.inc();

            String alertUID = UUID.randomUUID().toString();
            value.setAlertId(alertUID);

            ProvenanceLevel provenanceLevel = value.getProvenanceLevel();

            if (provenanceLevel != ProvenanceLevel.NONE) {
                ctx.output(OutputTags.DETAILED_PROVENANCE, buildProvenanceLog(value, alertUID, currentTimestamp, provenanceLevel));
            }

            ctx.output(OutputTags.ANOMALY_ALERT, new AnomalyAlert(alertUID, value.getKey()));
        }

        out.collect(value);
    }

    private GraphProvenanceLog buildProvenanceLog(AnomalyDetectionResult value, String alertUID, long timestamp, ProvenanceLevel provenanceLevel) {
        GraphUrdData graph = value.getUrdData();
        ProvenanceGraphMeta meta = graph.getGraphMetadata();

        GraphProvenanceLog log = new GraphProvenanceLog();
        log.setAlertId(alertUID);
        log.setSensorId(value.getKey());
        log.setTimestamp(timestamp);
        log.setMinTimestamp(value.getMinTimestamp());
        log.setMaxTimestamp(value.getMaxTimestamp());
        log.setProvenanceLevel(provenanceLevel);
        log.setParentRefs(graph.getParentRefs());
        log.setKind(graph.getKind());
        if (meta != null) {
            log.setSharedSubgraphId(meta.getSharedSubgraphId());
            log.setDepth(meta.getDepth());
            log.setFanIn(meta.getFanIn());
        }

        // The StorageHint that StorageProvenanceControlFunction put on the readings. It is taken from the
        // first reading that has one (DETAILED), or derived from the level. The router uses it only when
        // the level is absent.
        StorageHint capturedHint = null;

        switch (provenanceLevel) {
            case DETAILED -> {
                List<GraphProvenanceLog.ReadingRef> refs = new ArrayList<>();
                // Capture one shared block: all readings of one sensor in one window carry the same location
                // metadata, so the first reading with metadata is enough. The router writes the shared
                // metadata document from it (deduplication on) or embeds it in the alert document
                // (deduplication off).
                JoinedMetadata sharedBlock = null;
                Collection<UrdTuple> detailed = graph.getAggregateListProvenance();
                if (detailed != null) {
                    for (UrdTuple tuple : detailed) {
                        EnrichedSensorReading reading = (EnrichedSensorReading) tuple;
                        refs.add(new GraphProvenanceLog.ReadingRef(reading.getUID(), reading.getTimestamp(), reading.getValue()));
                        if (sharedBlock == null && reading.getJoinedMetadata() != null) {
                            sharedBlock = reading.getJoinedMetadata();
                        }
                        if (capturedHint == null && reading.getStorageHint() != null) {
                            capturedHint = reading.getStorageHint();
                        }
                    }
                }
                log.setDetailedProvenance(refs);
                log.setTupleCount(refs.size());
                if (sharedBlock != null) {
                    // Keep the hash consistent with the embedded content: the router uses
                    // sharedSubgraphId as the subgraph doc's _id and joinedMetadata as its body, so both
                    // must come from the same snapshot (defends against a mid-window metadata version change).
                    log.setJoinedMetadata(sharedBlock);
                    log.setSharedSubgraphId(sharedBlock.getSharedSubgraphId());
                }
            }
            case SUMMARY -> {
                SummaryProvenance summary = graph.getSummaryProvenance();
                log.setSummaryProvenance(summary);
                log.setTupleCount(summary != null ? summary.getTupleCount() : 0);
            }
            default -> {
                // NONE is filtered out before this method is reached.
            }
        }

        // Use the hint of the readings when there is one, else derive it from the level.
        log.setStorageHint(capturedHint != null ? capturedHint : StorageHint.fromLevel(provenanceLevel));

        return log;
    }
}
