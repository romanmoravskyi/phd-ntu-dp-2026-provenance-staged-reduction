package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;

/**
 * Sets the current provenance level on every joined reading. The level comes from the control stream
 * through broadcast state ({@link ProvenanceControlMessage}). Until the first control message arrives the
 * level is DETAILED.
 *
 * <p>The function runs after the join and before the window {@code keyBy}, so one level covers the whole
 * {@link EnrichedSensorReading}.
 *
 * <p>It also sets a {@link StorageHint} (EXPECT_DETAILED, EXPECT_SUMMARY or EXPECT_NONE) that is derived
 * from the level.
 */
public class StorageProvenanceControlFunction
        extends BroadcastProcessFunction<EnrichedSensorReading, ProvenanceControlMessage, EnrichedSensorReading> {

    public static final MapStateDescriptor<String, ProvenanceControlMessage> controlStateDescriptor = new MapStateDescriptor<>(
            "storageProvenanceControlState",
            Types.STRING,
            Types.POJO(ProvenanceControlMessage.class));

    @Override
    public void processElement(EnrichedSensorReading value, ReadOnlyContext ctx, Collector<EnrichedSensorReading> out) throws Exception {
        ReadOnlyBroadcastState<String, ProvenanceControlMessage> controlState = ctx.getBroadcastState(controlStateDescriptor);

        ProvenanceControlMessage provenanceControlMessage = controlState.get("control");

        if (provenanceControlMessage == null) {
            provenanceControlMessage = new ProvenanceControlMessage(ProvenanceLevel.DETAILED);
        }

        ProvenanceLevel level = provenanceControlMessage.getProvenanceMode();
        value.setProvenanceLevel(level);
        // Set the storage hint that belongs to the level.
        value.setStorageHint(StorageHint.fromLevel(level));
        out.collect(value);
    }

    @Override
    public void processBroadcastElement(ProvenanceControlMessage provenanceControlMessage, Context ctx, Collector<EnrichedSensorReading> out) throws Exception {
        BroadcastState<String, ProvenanceControlMessage> controlState = ctx.getBroadcastState(controlStateDescriptor);
        controlState.put("control", provenanceControlMessage);
    }
}
