package org.romanmoravskyi.phd.usecases.storageprovenance.sink;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.opensearch.sink.Opensearch2Sink;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;

/**
 * OpenSearch sink for provenance documents. {@code ProvenanceStorageRouterFunction} has already selected the
 * alias and built the document. The emitter only turns a {@link StorageDocument} into an
 * {@code IndexRequest}: it takes the target alias, sets {@code _id} when the router gave one (shared metadata
 * documents) and attaches the body.
 */
public class TieredOpenSearchSinkProvider {

    public static Opensearch2Sink<StorageDocument> createTieredProvenanceSink(ParameterTool applicationProperties) {
        return new Opensearch2SinkBuilder<StorageDocument>()
                .setBulkFlushMaxActions(applicationProperties.getInt("sink.opensearch.batch.size"))
                .setBulkFlushInterval(applicationProperties.getInt("sink.opensearch.batch.interval.milliseconds"))
                .setHosts(new HttpHost(
                        applicationProperties.get("sink.opensearch.hostname"),
                        applicationProperties.getInt("sink.opensearch.port")))
                .setEmitter((document, context, indexer) -> {
                    IndexRequest request = new IndexRequest(document.getTargetAlias());
                    if (document.getDocId() != null) {
                        request.id(document.getDocId());
                    }
                    request.source(document.getSource());
                    indexer.add(request);
                })
                .build();
    }
}
