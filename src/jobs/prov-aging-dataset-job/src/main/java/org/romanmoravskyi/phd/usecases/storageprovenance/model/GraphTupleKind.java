package org.romanmoravskyi.phd.usecases.storageprovenance.model;

/**
 * Kind of a node in the provenance graph. It is separate from
 * {@code org.romanmoravskyi.phd.provenance.tuple.UrdTupleType}, which the phd-urd library uses to walk
 * the lineage.
 */
public enum GraphTupleKind {
    SOURCE,
    MAP,
    JOIN,
    AGGREGATE
}
