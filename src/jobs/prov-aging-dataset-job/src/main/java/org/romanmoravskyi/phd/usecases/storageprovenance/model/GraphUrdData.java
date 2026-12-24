package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.romanmoravskyi.phd.provenance.model.UrdData;

import java.util.List;

/**
 * Provenance payload with graph structure. It extends {@link UrdData} of the phd-urd library, so it works
 * with the library interfaces {@code ProvenanceAggregateStrategy} and {@code Accumulator}, and adds the
 * graph fields that are stored.
 *
 * <p>The three added fields are not transient, unlike {@link UrdData#getAggregateListProvenance()}. The
 * job registers this class with Kryo.
 */
@Getter
@Setter
@ToString(callSuper = true)
public class GraphUrdData extends UrdData {

    /** UIDs of the parent tuples that this node was derived from. */
    private List<Long> parentRefs;

    /** {@code sharedSubgraphId} (content hash), {@code depth}, {@code fanIn}. */
    private ProvenanceGraphMeta graphMetadata;

    /** SOURCE / MAP / JOIN / AGGREGATE. */
    private GraphTupleKind kind;

    public GraphUrdData() {
        super();
    }
}
