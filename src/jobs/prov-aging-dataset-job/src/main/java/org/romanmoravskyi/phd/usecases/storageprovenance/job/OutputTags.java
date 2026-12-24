package org.romanmoravskyi.phd.usecases.storageprovenance.job;

import org.apache.flink.util.OutputTag;
import org.romanmoravskyi.phd.common.model.AnomalyAlert;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;

/**
 * Side-output tags. Despite its name, {@code DETAILED_PROVENANCE} carries the provenance log of both
 * the DETAILED and the SUMMARY level. NONE emits nothing.
 */
public class OutputTags {
    public static final OutputTag<AnomalyAlert> ANOMALY_ALERT = new OutputTag<>("anomaly-alert") {};
    public static final OutputTag<GraphProvenanceLog> DETAILED_PROVENANCE = new OutputTag<>("detailed-provenance") {};
}
