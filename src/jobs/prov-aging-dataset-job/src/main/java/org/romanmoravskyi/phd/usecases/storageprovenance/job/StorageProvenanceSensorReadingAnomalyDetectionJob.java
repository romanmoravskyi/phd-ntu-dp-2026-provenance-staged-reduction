package org.romanmoravskyi.phd.usecases.storageprovenance.job;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.romanmoravskyi.phd.Job;
import org.romanmoravskyi.phd.common.helpers.SinkProvider;
import org.romanmoravskyi.phd.common.helpers.SourceProvider;
import org.romanmoravskyi.phd.common.model.SenMLPack;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.function.SenMLPackFlatMapFunction;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.SensorReading;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.source.ProvenanceControlSource;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.AnomalyDetectionResultProcessFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.ProvenanceStorageRouterFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorMetadataMapFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorReadingAnomalyDetectionAggregateFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.SensorReadingMetadataJoinFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.StorageLifecycleCoordinator;
import org.romanmoravskyi.phd.usecases.storageprovenance.function.StorageProvenanceControlFunction;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.AnomalyDetectionResult;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.EnrichedSensorReading;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphUrdData;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.LocationBlock;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.ProvenanceGraphMeta;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.storageprovenance.sink.OpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.storageprovenance.sink.TieredOpenSearchSinkProvider;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.ScheduledControlSource;
import org.romanmoravskyi.phd.usecases.storageprovenance.source.SensorMetadataSourceFactory;

import java.time.Duration;

/**
 * The dataset job: joins readings with sensor metadata, detects anomalies in 60 s windows and stores
 * the provenance of every alert in OpenSearch as a graph.
 *
 * <pre>
 * readings Kafka ─► flat map ─────────┐ keyBy(sensorId)
 *                                      ├─► join (KeyedCoProcess) ─► set level (broadcast) ─► keyBy(sensorId)
 * metadata Kafka ─► map ──────────────┘            ▲                        │
 *                                control source ───┘ (parallelism 1)        ▼
 *                                                        60s tumbling window aggregate ─► process
 *                                                                                          │ main and side outputs
 *                                                                                          ▼
 *              aggregated results OpenSearch · alert Kafka · provenance-storage-router ─► provenance OpenSearch sink
 * </pre>
 *
 * <p>{@link ProvenanceStorageRouterFunction} removes repeated shared metadata blocks and selects the alias
 * by level; {@link TieredOpenSearchSinkProvider} writes the documents. {@link #selectControlSource} selects
 * the source of the provenance level. {@link StorageLifecycleCoordinator} is a second consumer of the
 * control stream.
 *
 * <p>Operator uids and names:
 * <ul>
 *   <li>{@code readings-kafka-source}, {@code sensor-reading-map-function}</li>
 *   <li>{@code metadata-kafka-source}, {@code sensor-metadata-map-function}</li>
 *   <li>{@code sensor-reading-metadata-join-function}</li>
 *   <li>{@code provenance-control-source} (parallelism 1; scheduled or cpu)</li>
 *   <li>{@code storage-lifecycle-coordinator} (parallelism 1), {@code storage-lifecycle-coordinator-sink}</li>
 *   <li>{@code storage-provenance-control-function}</li>
 *   <li>{@code sensor-reading-anomaly-process-window-function}, {@code anomaly-detection-result-process-function}</li>
 *   <li>{@code provenance-storage-router}, {@code tiered-provenance-opensearch-sink}</li>
 *   <li>{@code aggregated-results-opensearch-sink}, {@code anomaly-alert-kafka-sink}</li>
 * </ul>
 */
public record StorageProvenanceSensorReadingAnomalyDetectionJob(String jobName) implements Job {

    public void run(StreamExecutionEnvironment executionEnvironment, ParameterTool parameters) throws Exception {
        // Register the model classes with Kryo. Flink uses Kryo for GraphUrdData, which is not a Flink POJO, and
        // for what it contains. The other classes use the POJO or the Avro serializer.
        executionEnvironment.getConfig().registerKryoType(GraphUrdData.class);
        executionEnvironment.getConfig().registerKryoType(ProvenanceGraphMeta.class);
        executionEnvironment.getConfig().registerKryoType(EnrichedSensorReading.class);
        executionEnvironment.getConfig().registerKryoType(GraphProvenanceLog.class);
        executionEnvironment.getConfig().registerKryoType(JoinedMetadata.class);
        executionEnvironment.getConfig().registerKryoType(SensorMetadata.class);
        executionEnvironment.getConfig().registerKryoType(LocationBlock.class);
        executionEnvironment.getConfig().registerKryoType(StorageDocument.class);

        // Readings source. One Kafka record is an RFC 8428 SenML pack. The flat map unpacks it and keeps
        // only the configured OBIS registers; SenMLPackFlatMapFunction explains the field mapping. The
        // Grafana dashboard selects this task by the source name "readings-kafka-source".
        KafkaSource<SenMLPack> readingsSource = SourceProvider.getSenMLPackKafkaSource(parameters);
        SingleOutputStreamOperator<SensorReading> readingStream = executionEnvironment
                .fromSource(readingsSource, WatermarkStrategy.noWatermarks(), "readings-kafka-source")
                .uid("readings-kafka-source")
                .name("readings-kafka-source")
                .flatMap(new SenMLPackFlatMapFunction(parameters))
                .uid("sensor-reading-map-function")
                .name("sensor-reading-map-function");

        // Metadata dimension source (package-local factory; EARLIEST offsets).
        KafkaSource<SensorMetadata> metadataSource = SensorMetadataSourceFactory.create(parameters);
        SingleOutputStreamOperator<SensorMetadata> metadataStream = executionEnvironment
                .fromSource(metadataSource, WatermarkStrategy.noWatermarks(), "metadata-kafka-source")
                .uid("metadata-kafka-source")
                .name("metadata-kafka-source")
                .map(new SensorMetadataMapFunction())
                .uid("sensor-metadata-map-function")
                .name("sensor-metadata-map-function");

        // Join readings against the latest metadata per sensor -> EnrichedSensorReading (graph node: JOIN).
        SingleOutputStreamOperator<EnrichedSensorReading> enrichedStream = readingStream
                .keyBy(SensorReading::getKey)
                .connect(metadataStream.keyBy(SensorMetadata::getSensorId))
                .process(new SensorReadingMetadataJoinFunction())
                .uid("sensor-reading-metadata-join-function")
                .name("sensor-reading-metadata-join-function");

        // Source of the provenance level, selected by control.source.type: scheduled (default, a fixed
        // schedule) or cpu (reacts to CPU and heap load). It feeds both the broadcast and the
        // StorageLifecycleCoordinator.
        DataStream<ProvenanceControlMessage> controlStream = executionEnvironment
                .fromSource(selectControlSource(parameters), WatermarkStrategy.noWatermarks(), "provenance-control-source")
                .returns(Types.POJO(ProvenanceControlMessage.class))
                .setParallelism(1)
                .uid("provenance-control-source")
                .name("provenance-control-source");

        BroadcastStream<ProvenanceControlMessage> controlBroadcastStream = controlStream
                .broadcast(StorageProvenanceControlFunction.controlStateDescriptor);

        // Second consumer of the control stream: on level changes it sends index requests to OpenSearch
        // (see StorageLifecycleCoordinator). It is always in the job graph; with
        // storage.coordinator.enabled=false it only logs. The discarding sink closes the branch.
        controlStream
                .process(new StorageLifecycleCoordinator(parameters))
                .returns(Types.VOID)
                .setParallelism(1)
                .uid("storage-lifecycle-coordinator")
                .name("storage-lifecycle-coordinator")
                .addSink(new DiscardingSink<>())
                .setParallelism(1)
                .uid("storage-lifecycle-coordinator-sink")
                .name("storage-lifecycle-coordinator-sink");

        // Stamp the level onto the enriched tuple (the pre-shuffle broadcast-apply vertex).
        SingleOutputStreamOperator<EnrichedSensorReading> stampedStream = enrichedStream
                .connect(controlBroadcastStream)
                .process(new StorageProvenanceControlFunction())
                .uid("storage-provenance-control-function")
                .name("storage-provenance-control-function");

        SingleOutputStreamOperator<AnomalyDetectionResult> anomalyResultsDataStream = stampedStream
                .keyBy(new EnrichedSensorReadingKeySelector())
                .window(TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(parameters.getInt("processing.windows.size.seconds"))))
                .aggregate(new SensorReadingAnomalyDetectionAggregateFunction())
                .uid("sensor-reading-anomaly-process-window-function")
                .name("sensor-reading-anomaly-process-window-function")
                .process(new AnomalyDetectionResultProcessFunction())
                .uid("anomaly-detection-result-process-function")
                .name("anomaly-detection-result-process-function");

        // Provenance side output -> router -> OpenSearch sink. The router removes repeated shared blocks
        // and selects the alias; the sink indexes the StorageDocuments as they are.
        anomalyResultsDataStream
                .getSideOutput(OutputTags.DETAILED_PROVENANCE)
                .process(new ProvenanceStorageRouterFunction(parameters))
                .uid("provenance-storage-router")
                .name("provenance-storage-router")
                .sinkTo(TieredOpenSearchSinkProvider.createTieredProvenanceSink(parameters))
                .uid("tiered-provenance-opensearch-sink")
                .name("tiered-provenance-opensearch-sink");

        // Alerts go to Kafka, aggregated window results go to OpenSearch.
        anomalyResultsDataStream
                .getSideOutput(OutputTags.ANOMALY_ALERT)
                .sinkTo(SinkProvider.getAnomalyAlertKafkaSink(parameters))
                .uid("anomaly-alert-kafka-sink")
                .name("anomaly-alert-kafka-sink");

        anomalyResultsDataStream
                .sinkTo(OpenSearchSinkProvider.createAnomalyDetectionResultSink(parameters))
                .uid("aggregated-results-opensearch-sink")
                .name("aggregated-results-opensearch-sink");

        executionEnvironment.execute(jobName);
    }

    /**
     * Select the control source by {@code control.source.type}. Both sources emit
     * {@link ProvenanceControlMessage}. An unknown value is an error.
     *
     * <ul>
     *   <li>{@code scheduled} (default): {@link ScheduledControlSource}, a fixed schedule of levels.</li>
     *   <li>{@code cpu}: {@link ProvenanceControlSource}, reacts to CPU and heap load. The dataset
     *       generation does not use it.</li>
     * </ul>
     */
    private static Source<ProvenanceControlMessage, ?, ?> selectControlSource(ParameterTool parameters) {
        String type = parameters.get("control.source.type", "scheduled");
        return switch (type) {
            case "scheduled" -> new ScheduledControlSource(parameters);
            case "cpu" -> new ProvenanceControlSource(parameters);
            default -> throw new IllegalArgumentException(
                    "Unknown control.source.type '" + type + "' (expected: scheduled | cpu)");
        };
    }

    /**
     * A named class and not the method reference {@code EnrichedSensorReading::getKey}. That reference and
     * {@code SensorReading::getKey} (used by the join above) have the same implementation method,
     * {@code BaseTuple.getKey}. {@code $deserializeLambda$} looks only at the implementation method, so on
     * the cluster the window selector would become the one that casts to SensorReading, and every element
     * would fail with a ClassCastException.
     */
    private static final class EnrichedSensorReadingKeySelector
            implements KeySelector<EnrichedSensorReading, String> {
        @Override
        public String getKey(EnrichedSensorReading value) {
            return value.getKey();
        }
    }
}
