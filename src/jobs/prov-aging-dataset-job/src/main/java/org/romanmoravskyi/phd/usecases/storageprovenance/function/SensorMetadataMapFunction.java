package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.common.functions.MapFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

/**
 * Passes the metadata records through unchanged. The join needs the full Avro {@code SensorMetadata}
 * record to compute the content hashes. The function gives the metadata branch its own named operator
 * in the job graph and in the metrics.
 */
public class SensorMetadataMapFunction implements MapFunction<SensorMetadata, SensorMetadata> {

    @Override
    public SensorMetadata map(SensorMetadata value) {
        return value;
    }
}
