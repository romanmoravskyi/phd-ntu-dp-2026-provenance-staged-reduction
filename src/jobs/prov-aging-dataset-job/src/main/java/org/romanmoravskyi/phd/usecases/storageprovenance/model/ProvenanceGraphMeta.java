package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;

/**
 * Graph metadata of a {@link GraphUrdData} node.
 *
 * <ul>
 *   <li>{@code sharedSubgraphId}: SHA-256 (64 lowercase hex characters) of the shared location and
 *       metadata block; the key for deduplication. {@code null} while metadata has not arrived.</li>
 *   <li>{@code depth}: longest path from a source node (a reading has depth 0, the join node depth 1, the
 *       window aggregate depth {@code maxParentDepth + 1}).</li>
 *   <li>{@code fanIn}: number of direct parents of the node (join: 2, aggregate: number of readings in the
 *       window).</li>
 * </ul>
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class ProvenanceGraphMeta implements Serializable {

    private String sharedSubgraphId;
    private int depth;
    private int fanIn;
}
