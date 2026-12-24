package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.GraphProvenanceLog;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.JoinedMetadata;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageDocument;
import org.romanmoravskyi.phd.usecases.storageprovenance.model.StorageHint;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Removes repeated shared metadata blocks and selects the target index by provenance level.
 *
 * <p>Turns every {@link GraphProvenanceLog} into one or two {@link StorageDocument}s, which the sink
 * indexes as they are. This is a {@link ProcessFunction} with {@code open()} and not a part of the sink:
 * the emitter of {@code Opensearch2Sink} is a serializable lambda without {@code RuntimeContext},
 * metrics or state, so the cache, the counters and the routing cannot be there.
 *
 * <p><b>What is deduplicated:</b> the shared location block, identified by its content hash
 * ({@code sharedSubgraphId}). The stream is keyed by {@code sensorId}, so sensors of one location are
 * spread over all subtasks. Each subtask therefore has its own bounded cache. The hash is computed once
 * in the join and arrives with the log; it is not computed again here.
 *
 * <p><b>The result does not depend on the cache.</b> The {@code _id} of a shared metadata document is its
 * content hash. Writing it again after a cache eviction or a restart overwrites it with the same
 * content. As long as the alias points to the same index, there is no duplicate.
 *
 * <p>Routing:
 * <table>
 *   <tr><th>Level / state</th><th>Alias</th><th>docId</th><th>Counters</th></tr>
 *   <tr><td>NONE</td><td>none</td><td>none</td><td>(emits nothing)</td></tr>
 *   <tr><td>SUMMARY</td><td>summary</td><td>null</td><td>none</td></tr>
 *   <tr><td>DETAILED, deduplication on, hash not in cache</td><td>subgraphs + detailed</td><td>hash / null</td>
 *       <td>dedupMisses, subgraphDocsWritten, refDocsWritten</td></tr>
 *   <tr><td>DETAILED, deduplication on, hash in cache</td><td>detailed</td><td>null</td>
 *       <td>dedupHits, refDocsWritten</td></tr>
 *   <tr><td>DETAILED, deduplication off or no hash</td><td>detailed</td><td>null</td><td>fullDocsWritten</td></tr>
 * </table>
 */
public class ProvenanceStorageRouterFunction extends ProcessFunction<GraphProvenanceLog, StorageDocument> {

    private final boolean dedupEnabled;
    private final int cacheMaxEntries;
    private final String detailedAlias;
    private final String summaryAlias;
    private final String subgraphsAlias;

    // Per-subtask, bounded, content-hash LRU (set in open(); never serialized).
    private transient BoundedLruSet subgraphCache;

    private transient Counter dedupHits;
    private transient Counter dedupMisses;
    private transient Counter subgraphDocsWritten;
    private transient Counter refDocsWritten;
    private transient Counter fullDocsWritten;

    public ProvenanceStorageRouterFunction(ParameterTool parameters) {
        this.dedupEnabled = parameters.getBoolean("dedup.enabled", true);
        this.cacheMaxEntries = parameters.getInt("dedup.cache.maxEntries", 10_000);
        this.detailedAlias = parameters.get("sink.opensearch.provenance.detailed.alias", "provenance-detailed-write");
        this.summaryAlias = parameters.get("sink.opensearch.provenance.summary.alias", "provenance-summary-write");
        this.subgraphsAlias = parameters.get("sink.opensearch.provenance.subgraphs.alias", "provenance-subgraphs-write");
    }

    @Override
    public void open(Configuration parameters) {
        subgraphCache = new BoundedLruSet(cacheMaxEntries);

        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();
        dedupHits = metricGroup.counter("dedupHits");
        dedupMisses = metricGroup.counter("dedupMisses");
        subgraphDocsWritten = metricGroup.counter("subgraphDocsWritten");
        refDocsWritten = metricGroup.counter("refDocsWritten");
        fullDocsWritten = metricGroup.counter("fullDocsWritten");
    }

    @Override
    public void processElement(GraphProvenanceLog log, Context ctx, Collector<StorageDocument> out) {
        ProvenanceLevel level = log.getProvenanceLevel();

        // The captured level decides the route. Only when it is absent is the StorageHint used that
        // StorageProvenanceControlFunction put on the readings.
        if (level == null) {
            StorageHint hint = log.getStorageHint();
            if (hint != null) {
                level = hint.expectedLevel();
            }
        }

        // NONE: nothing is captured, so nothing is stored. The process function already skips the
        // provenance side output at NONE; guard here anyway so the router is correct in isolation.
        if (level == null || level == ProvenanceLevel.NONE) {
            return;
        }

        switch (level) {
            case SUMMARY -> out.collect(summaryDocument(log));
            case DETAILED -> routeDetailed(log, out);
            default -> {
                // unreachable (NONE handled above)
            }
        }
    }

    private void routeDetailed(GraphProvenanceLog log, Collector<StorageDocument> out) {
        String hash = log.getSharedSubgraphId();

        if (dedupEnabled && hash != null) {
            // get() (accessOrder=true) moves a hit to most-recently-used; a null return means a miss.
            boolean hit = subgraphCache.get(hash) != null;
            if (hit) {
                dedupHits.inc();
            } else {
                dedupMisses.inc();
                out.collect(new StorageDocument(subgraphsAlias, hash, subgraphSource(log, hash)));
                subgraphDocsWritten.inc();
                subgraphCache.put(hash, Boolean.TRUE);
            }
            // Always write the per-alert reference doc (no embedded location block).
            out.collect(new StorageDocument(detailedAlias, null, referenceDocSource(log, hash)));
            refDocsWritten.inc();
        } else {
            // Dedup off, or the tuple was metadata-pending (no shared subgraph): one self-contained flat
            // doc with the location block embedded when present. In the worst case every document is like this.
            out.collect(new StorageDocument(detailedAlias, null, flatDocSource(log)));
            fullDocsWritten.inc();
        }
    }

    // ---- document shaping (field names match deploy/opensearch/*.json mappings) ----

    /** Content-addressed shared-subgraph doc: {@code _id = hash}, body = the shared location/metadata block. */
    private static Map<String, Object> subgraphSource(GraphProvenanceLog log, String hash) {
        Map<String, Object> source = new HashMap<>();
        source.put("subgraphId", hash);
        putLocationBlock(source, log.getJoinedMetadata());
        return source;
    }

    /** Per-alert DETAILED reference doc: private lineage only, the shared block replaced by a reference. */
    private static Map<String, Object> referenceDocSource(GraphProvenanceLog log, String hash) {
        Map<String, Object> source = perAlertCommon(log);
        source.put("sharedSubgraphRef", hash);

        Map<String, Object> provenance = new HashMap<>();
        provenance.put("readings", readings(log));
        source.put("provenance", provenance);
        return source;
    }

    /** Per-alert DETAILED flat doc: everything embedded (private lineage + the location block when present). */
    private static Map<String, Object> flatDocSource(GraphProvenanceLog log) {
        Map<String, Object> source = perAlertCommon(log);
        // For information only: this document already contains the location block. The field is not named
        // "sharedSubgraphRef", because that name means "read this id from the shared metadata index",
        // and on this path no such document was written. It is null when metadata had not arrived yet.
        source.put("sharedSubgraphId", log.getSharedSubgraphId());

        Map<String, Object> provenance = new HashMap<>();
        provenance.put("readings", readings(log));
        putLocationBlock(provenance, log.getJoinedMetadata());
        source.put("provenance", provenance);
        return source;
    }

    /** SUMMARY doc: window bounds + tuple count only. */
    private StorageDocument summaryDocument(GraphProvenanceLog log) {
        Map<String, Object> source = new HashMap<>();
        source.put("sensorId", log.getSensorId());
        source.put("windowStart", log.getMinTimestamp());
        source.put("windowEnd", log.getMaxTimestamp());
        source.put("provenanceLevel", log.getProvenanceLevel() != null ? log.getProvenanceLevel().toString() : null);
        source.put("tupleCount", log.getTupleCount());

        Map<String, Object> summary = new HashMap<>();
        summary.put("tupleCount", log.getSummaryProvenance() != null
                ? log.getSummaryProvenance().getTupleCount()
                : log.getTupleCount());
        source.put("summary", summary);

        return new StorageDocument(summaryAlias, null, source);
    }

    private static Map<String, Object> perAlertCommon(GraphProvenanceLog log) {
        Map<String, Object> source = new HashMap<>();
        source.put("alertId", log.getAlertId());
        source.put("sensorId", log.getSensorId());
        source.put("timestamp", log.getTimestamp());
        source.put("windowStart", log.getMinTimestamp());
        source.put("windowEnd", log.getMaxTimestamp());
        source.put("provenanceLevel", log.getProvenanceLevel() != null ? log.getProvenanceLevel().toString() : null);
        source.put("parentRefs", log.getParentRefs());
        source.put("tupleCount", log.getTupleCount());
        source.put("kind", log.getKind() != null ? log.getKind().toString() : null);
        source.put("depth", log.getDepth());
        source.put("fanIn", log.getFanIn());
        return source;
    }

    private static List<Map<String, Object>> readings(GraphProvenanceLog log) {
        List<Map<String, Object>> readings = new ArrayList<>();
        if (log.getDetailedProvenance() != null) {
            for (GraphProvenanceLog.ReadingRef ref : log.getDetailedProvenance()) {
                Map<String, Object> item = new HashMap<>();
                item.put("uid", ref.getUid());
                item.put("timestamp", ref.getTimestamp());
                item.put("value", ref.getValue());
                readings.add(item);
            }
        }
        return readings;
    }

    /**
     * Copy the fields of the shared block into {@code target} (they match the mapping of the shared
     * metadata index).
     *
     * <p><b>Every field written here must be covered by the {@code sharedSubgraphId} hash</b>
     * ({@code SensorReadingMetadataJoinFunction#sharedBlockBytes}). A cache hit suppresses the write, so a
     * field that changes without changing the hash would keep its first value in the store. When a field is
     * added below, add it to the hash as well.
     *
     * <p>{@code metadataUid} is not written here. It is the digest of the whole metadata record with
     * {@code sensorId}, so it belongs to one sensor and is not shared. It is kept in {@code parentRefs} of
     * every joined node.
     */
    private static void putLocationBlock(Map<String, Object> target, JoinedMetadata block) {
        if (block == null) {
            return;
        }
        target.put("locationId", block.getLocationId());
        target.put("locationName", block.getLocationName());
        target.put("region", block.getRegion());
        target.put("facilityType", block.getFacilityType());
        target.put("geohash", block.getGeohash());
        target.put("firmwareVersion", block.getFirmwareVersion());
        target.put("updatedAt", block.getUpdatedAt());
    }

    /**
     * Bounded, access-ordered LRU used as a hash <i>set</i> (the {@code Boolean} value is a placeholder).
     * {@code accessOrder=true} makes {@link LinkedHashMap#get(Object)} on a hit promote the entry to
     * most-recently-used; {@link #removeEldestEntry} evicts the least-recently-used once the bound is
     * exceeded. Static and self-contained so it never captures the enclosing function (it is transient).
     */
    private static final class BoundedLruSet extends LinkedHashMap<String, Boolean> {
        private final int maxEntries;

        private BoundedLruSet(int maxEntries) {
            super(16, 0.75f, true);
            this.maxEntries = maxEntries;
        }

        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > maxEntries;
        }
    }
}
