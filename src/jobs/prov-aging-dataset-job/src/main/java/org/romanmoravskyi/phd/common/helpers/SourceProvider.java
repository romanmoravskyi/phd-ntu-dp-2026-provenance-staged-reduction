package org.romanmoravskyi.phd.common.helpers;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.AvroDeserializationSchema;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.romanmoravskyi.phd.common.model.SenMLPack;

/**
 * Kafka source for the readings stream.
 *
 * <p>Starts from the committed offsets of the consumer group, or from the earliest offset when the
 * group has none. A job that is submitted again therefore continues after the last committed reading.
 *
 * <p>One Kafka record is a {@link SenMLPack} (RFC 8428): several SenML records of one meter.
 * {@code SenMLPackFlatMapFunction} unpacks it into single readings.
 */
public class SourceProvider {

    public static KafkaSource<SenMLPack> getSenMLPackKafkaSource(ParameterTool parameters) {
        return KafkaSource.<SenMLPack>builder()
                .setBootstrapServers(parameters.get("source.bootstrap.servers"))
                .setTopics(parameters.get("source.topic"))
                .setGroupId(parameters.get("source.group"))
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(AvroDeserializationSchema.forSpecific(SenMLPack.class))
                .build();
    }
}
