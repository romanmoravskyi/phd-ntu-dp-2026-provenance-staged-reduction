package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;
import java.util.Map;

/**
 * OpenSearch document that is ready to be indexed. {@code ProvenanceStorageRouterFunction} creates it and
 * {@code TieredOpenSearchSinkProvider} turns it into one {@code IndexRequest}.
 *
 * <ul>
 *   <li>{@code targetAlias}: the write alias (detailed, summary or subgraphs).</li>
 *   <li>{@code docId}: the OpenSearch {@code _id}. {@code null} for alert and summary documents, which get an
 *       automatic id. The content hash for shared metadata documents, so that a second write overwrites
 *       the document with the same content.</li>
 *   <li>{@code source}: the document body as a plain {@code Map}; the field names match the index templates
 *       in {@code deploy/opensearch/}.</li>
 * </ul>
 *
 * <p>A mutable class with a no-argument constructor. Flink serializes it as a POJO.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class StorageDocument implements Serializable {

    /** Write alias to index into (e.g. {@code provenance-detailed-write}). */
    private String targetAlias;

    /** OpenSearch {@code _id}; {@code null} = auto-generated (per-alert / summary), set = content-addressed. */
    private String docId;

    /** Document body; keys match the deploy-side index-template mappings. */
    private Map<String, Object> source;
}
