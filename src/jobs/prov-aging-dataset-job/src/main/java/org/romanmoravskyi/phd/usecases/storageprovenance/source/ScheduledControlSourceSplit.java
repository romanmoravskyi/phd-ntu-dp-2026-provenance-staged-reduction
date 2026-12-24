package org.romanmoravskyi.phd.usecases.storageprovenance.source;

import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The single split of {@link ScheduledControlSource}. The source has parallelism 1 and no work to divide,
 * so the split holds only an id.
 */
public record ScheduledControlSourceSplit(String splitId) implements SourceSplit {
}
