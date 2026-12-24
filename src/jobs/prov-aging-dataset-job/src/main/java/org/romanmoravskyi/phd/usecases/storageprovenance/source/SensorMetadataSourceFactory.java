package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;

/**
 * Kafka source for the sensor metadata stream.
 *
 * <p>It always reads from the earliest offset, so the metadata that the load generator sends at its start is
 * read even when the job starts later. The brokers come from {@code source.bootstrap.servers}, the topic and
 * the group from {@code source.metadata.topic} and {@code source.metadata.group}.
 */
public class SensorMetadataSourceFactory {

    public static KafkaSource<SensorMetadata> create(ParameterTool parameters) {
        return KafkaSource.<SensorMetadata>builder()
                .setBootstrapServers(parameters.get("source.bootstrap.servers"))
                .setTopics(parameters.get("source.metadata.topic"))
                .setGroupId(parameters.get("source.metadata.group"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(AvroDeserializationSchema.forSpecific(SensorMetadata.class))
                .build();
    }
}
