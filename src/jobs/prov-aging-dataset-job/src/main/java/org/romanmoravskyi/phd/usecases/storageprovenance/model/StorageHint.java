package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

/**
 * Storage hint. {@code StorageProvenanceControlFunction} derives it from the {@link ProvenanceLevel} and sets
 * it on every {@link EnrichedSensorReading}, so the storage router has the intended target together with
 * the data.
 *
 * <p>The router uses the captured {@code ProvenanceLevel} and takes the hint only when that level is
 * absent. {@link #fromLevel} and {@link #expectedLevel()} are exact inverses.
 */
public enum StorageHint {

    /** DETAILED is expected: write to the detailed index. */
    EXPECT_DETAILED,

    /** SUMMARY is expected: write to the summary index. */
    EXPECT_SUMMARY,

    /** NONE: nothing is captured, so nothing is stored. */
    EXPECT_NONE;

    /** Derive the hint from a captured level; a {@code null} level maps to the safe {@link #EXPECT_DETAILED}. */
    public static StorageHint fromLevel(ProvenanceLevel level) {
        if (level == null) {
            return EXPECT_DETAILED;
        }
        return switch (level) {
            case DETAILED -> EXPECT_DETAILED;
            case SUMMARY -> EXPECT_SUMMARY;
            case NONE -> EXPECT_NONE;
        };
    }

    /** The {@link ProvenanceLevel} this hint expects (inverse of {@link #fromLevel}). */
    public ProvenanceLevel expectedLevel() {
        return switch (this) {
            case EXPECT_DETAILED -> ProvenanceLevel.DETAILED;
            case EXPECT_SUMMARY -> ProvenanceLevel.SUMMARY;
            case EXPECT_NONE -> ProvenanceLevel.NONE;
        };
    }
}
