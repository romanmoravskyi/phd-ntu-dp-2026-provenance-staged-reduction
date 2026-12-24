package org.romanmoravskyi.phd.usecases.storageprovenance.function;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.usecases.adaptiveprovenance.model.ProvenanceControlMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Turns changes of the provenance level into OpenSearch index actions. It is a second consumer of the
 * control stream (parallelism 1), next to the broadcast that sets the level on the readings, and calls
 * {@link OpenSearchAdminClient}. It emits nothing; a discarding sink closes the branch.
 *
 * <p>The dataset of this repository is generated with a constant level DETAILED
 * ({@code control.schedule=0s:DETAILED}). There are then no level changes, and the only action is to set
 * the refresh interval of the detailed write index to {@value #RELAXED_REFRESH_INTERVAL}.
 *
 * <p><b>Actions.</b> The first message sets the starting level. After that an action batch runs only when
 * the level changes:
 * <table>
 *   <caption>level change and REST actions</caption>
 *   <tr><th>Change</th><th>Actions</th><th>Reason</th></tr>
 *   <tr><td><b>Out of DETAILED</b> (to SUMMARY or NONE)</td>
 *       <td>{@code POST /<detailed-alias>/_rollover}, take {@code old_index}, then
 *           {@code POST /<old_index>/_forcemerge?max_num_segments=1}, then
 *           {@code PUT /<old_index>/_settings {"index.refresh_interval":"1s"}}</td>
 *       <td>Only windows that are still open write detailed records after this, and those go to the new
 *           index. So the old index can be merged at once.</td></tr>
 *   <tr><td><b>Into DETAILED</b></td>
 *       <td>find the write index of the alias, then
 *           {@code PUT /<write-index>/_settings {"index.refresh_interval":"30s"}}</td>
 *       <td>Fewer refreshes make the coming writes cheaper. Only the write index is changed: a settings
 *           call through the alias would change the closed indices too.</td></tr>
 *   <tr><td>Between SUMMARY and NONE</td><td>none</td><td>No detailed index is being written.</td></tr>
 * </table>
 *
 * <p><b>The long refresh interval is kept while the level is DETAILED.</b> The alias can be rolled over
 * during this time, and the new index starts with the {@code 1s} of its index template. So the
 * coordinator looks up the write index again on the control heartbeat, at most once per
 * {@code storage.coordinator.refresh.recheck.interval.ms} (default 30000), and sets the interval again
 * when the write index has changed. The same check covers a job that starts at DETAILED, and a change
 * into DETAILED whose batch the rate limit suppressed. The rate limit does not apply to it.
 *
 * <p><b>Rate limit.</b> Two action batches are at least
 * {@code storage.coordinator.min.action.interval.ms} apart (default 60000). A suppressed batch is counted
 * in {@code suppressedActions} and logged. Changes between SUMMARY and NONE have no batch and are not
 * counted.
 *
 * <p><b>Switches.</b> With {@code storage.coordinator.enabled=false} the operator stays in the job graph and
 * logs level changes, but sends no request. With
 * {@code storage.coordinator.refresh.relax.enabled=false} (default {@code true}) it never changes a refresh
 * interval, in either direction, and {@code refreshRelaxActions} stays 0; rollover and force-merge still
 * run. All five counters are registered in every configuration.
 *
 * <p><b>Failures.</b> A failed request is logged and counted in {@code actionFailures}, and the job goes on
 * (see {@link OpenSearchAdminClient}). Every action is logged with its duration.
 */
public class StorageLifecycleCoordinator extends ProcessFunction<ProvenanceControlMessage, Void> {

    private static final Logger LOG = LoggerFactory.getLogger(StorageLifecycleCoordinator.class);

    private static final long ADMIN_TIMEOUT_MS = 2000L;
    private static final String RESTORED_REFRESH_INTERVAL = "1s";
    private static final String RELAXED_REFRESH_INTERVAL = "30s";
    private static final int FORCE_MERGE_SEGMENTS = 1;

    // Config (serialized with the function; primitives/Strings only).
    private final boolean enabled;
    private final boolean refreshRelaxEnabled;
    private final long minActionIntervalMs;
    private final long relaxRecheckIntervalMs;
    private final String detailedAlias;
    private final String osHost;
    private final int osPort;

    // Runtime state (transient; created in open()).
    private transient OpenSearchAdminClient client;
    private transient Counter rolloverActions;
    private transient Counter forceMergeActions;
    private transient Counter refreshRelaxActions;
    private transient Counter actionFailures;
    private transient Counter suppressedActions;

    // Transition tracking: null until the baseline (first) message is seen.
    private ProvenanceLevel lastLevel = null;
    // Timestamp (epoch ms) of the last action batch; 0 = none yet (never rate-limits the first batch).
    private long lastActionBatchMillis = 0L;
    // The write index this coordinator last successfully relaxed; null = the relax is not asserted anywhere.
    private String relaxedWriteIndex = null;
    // Timestamp (epoch ms) of the last write-index re-resolve; 0 = none yet (never delays the first check).
    private long lastRelaxCheckMillis = 0L;

    public StorageLifecycleCoordinator(ParameterTool parameters) {
        this.enabled = parameters.getBoolean("storage.coordinator.enabled", true);
        this.refreshRelaxEnabled = parameters.getBoolean("storage.coordinator.refresh.relax.enabled", true);
        this.minActionIntervalMs = parameters.getLong("storage.coordinator.min.action.interval.ms", 60_000L);
        this.relaxRecheckIntervalMs =
                parameters.getLong("storage.coordinator.refresh.recheck.interval.ms", 30_000L);
        this.detailedAlias = parameters.get("sink.opensearch.provenance.detailed.alias", "provenance-detailed-write");
        this.osHost = parameters.get("sink.opensearch.hostname", "localhost");
        this.osPort = parameters.getInt("sink.opensearch.port", 9200);
    }

    @Override
    public void open(Configuration parameters) {
        client = new OpenSearchAdminClient(osHost, osPort, Duration.ofMillis(ADMIN_TIMEOUT_MS));

        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();
        rolloverActions = metricGroup.counter("rolloverActions");
        forceMergeActions = metricGroup.counter("forceMergeActions");
        refreshRelaxActions = metricGroup.counter("refreshRelaxActions");
        actionFailures = metricGroup.counter("actionFailures");
        suppressedActions = metricGroup.counter("suppressedActions");

        LOG.info("StorageLifecycleCoordinator open: enabled={}, refreshRelaxEnabled={}, minActionInterval={}ms, relaxRecheckInterval={}ms, detailedAlias='{}', opensearch={}:{}",
                enabled, refreshRelaxEnabled, minActionIntervalMs, relaxRecheckIntervalMs, detailedAlias, osHost, osPort);
    }

    @Override
    public void processElement(ProvenanceControlMessage message, Context ctx, Collector<Void> out) {
        ProvenanceLevel newLevel = message.getProvenanceMode();
        if (newLevel == null) {
            return; // defensive: never act on a malformed control message
        }

        if (lastLevel == null) {
            // Baseline: the first message establishes the starting level; no transition action. A baseline of
            // DETAILED still needs the relax asserted, which the re-assertion path below does on this and every
            // subsequent heartbeat.
            lastLevel = newLevel;
            LOG.info("Coordinator baseline level = {}", newLevel);
            reassertRelaxIfWriteIndexChanged();
            return;
        }

        if (newLevel == lastLevel) {
            // Heartbeat, not a transition. The one thing that can drift between transitions is the write index
            // behind the detailed alias: an outside rollover, for example an ISM policy, can change it. So check it again.
            reassertRelaxIfWriteIndexChanged();
            return;
        }

        ProvenanceLevel previous = lastLevel;
        lastLevel = newLevel;
        onTransition(previous, newLevel);
    }

    private void onTransition(ProvenanceLevel previous, ProvenanceLevel next) {
        boolean demoteOutOfDetailed = previous == ProvenanceLevel.DETAILED && next != ProvenanceLevel.DETAILED;
        boolean promoteIntoDetailed = next == ProvenanceLevel.DETAILED;

        if (demoteOutOfDetailed) {
            // Detailed records stop, apart from windows that are still open. The index with the long refresh interval
            // is rolled over and set back to 1s below. When the batch is suppressed or the coordinator is
            // disabled, it stays the write index. Clearing the name also keeps a later change into DETAILED from
            // taking an old index for the current one.
            relaxedWriteIndex = null;
        }

        if (!demoteOutOfDetailed && !promoteIntoDetailed) {
            // SUMMARY <-> NONE: no detailed index is being written.
            LOG.info("Coordinator: transition {} -> {} needs no storage action", previous, next);
            return;
        }

        if (!enabled) {
            // Disabled: the operator stays in the job graph but takes no action.
            LOG.info("Coordinator disabled: observed {} transition {} -> {}, no storage action",
                    demoteOutOfDetailed ? "DEMOTE" : "PROMOTE", previous, next);
            return;
        }

        if (promoteIntoDetailed && !refreshRelaxEnabled) {
            // The refresh interval is the only action of a change into DETAILED, so with it switched off the
            // batch is empty. Return before the rate limit: an empty batch must not set
            // lastActionBatchMillis and must not count as suppressed. Otherwise it would delay the rollover
            // and force-merge of the next change out of DETAILED.
            LOG.info("Coordinator PROMOTE {} -> {}: refresh relax disabled, no storage action", previous, next);
            return;
        }

        long now = System.currentTimeMillis();
        long sinceLast = now - lastActionBatchMillis;
        if (lastActionBatchMillis != 0L && sinceLast < minActionIntervalMs) {
            suppressedActions.inc();
            LOG.info("Coordinator rate-limited: {} transition {} -> {} suppressed ({} ms since last batch < {} ms)",
                    demoteOutOfDetailed ? "DEMOTE" : "PROMOTE", previous, next, sinceLast, minActionIntervalMs);
            return;
        }
        lastActionBatchMillis = now;

        if (demoteOutOfDetailed) {
            demote(previous, next);
        } else {
            promote(previous, next);
        }
    }

    /**
     * Change out of DETAILED: roll over the detailed alias, force-merge the closed index to one segment
     * and set its refresh interval back to {@value #RESTORED_REFRESH_INTERVAL}. Each step is logged with
     * its duration. A failed step is counted in {@code actionFailures}, and the batch goes on to the next
     * step where that makes sense.
     *
     * <p>With {@code storage.coordinator.refresh.relax.enabled=false} the rollover and the force-merge run
     * unchanged and only the refresh interval is left alone.
     */
    private void demote(ProvenanceLevel previous, ProvenanceLevel next) {
        long t0 = System.currentTimeMillis();
        String oldIndex = client.rollover(detailedAlias);
        if (oldIndex == null) {
            actionFailures.inc();
            LOG.warn("Coordinator DEMOTE {} -> {}: rollover of '{}' failed; skipping force-merge/refresh",
                    previous, next, detailedAlias);
            return;
        }
        rolloverActions.inc();
        LOG.info("Coordinator DEMOTE {} -> {}: rolled over '{}' -> sealed '{}' ({} ms)",
                previous, next, detailedAlias, oldIndex, System.currentTimeMillis() - t0);

        long t1 = System.currentTimeMillis();
        if (client.forceMerge(oldIndex, FORCE_MERGE_SEGMENTS)) {
            forceMergeActions.inc();
            LOG.info("Coordinator DEMOTE {} -> {}: force-merged '{}' to {} segment ({} ms)",
                    previous, next, oldIndex, FORCE_MERGE_SEGMENTS, System.currentTimeMillis() - t1);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator DEMOTE {} -> {}: force-merge of '{}' failed", previous, next, oldIndex);
        }

        if (!refreshRelaxEnabled) {
            // The interval was never changed, so the index still has the 1s of its template. Without this
            // request refreshRelaxActions stays exactly 0 (see the class Javadoc).
            LOG.info("Coordinator DEMOTE {} -> {}: refresh relax disabled, leaving '{}' at its template refresh_interval",
                    previous, next, oldIndex);
            return;
        }

        long t2 = System.currentTimeMillis();
        if (client.putRefreshInterval(oldIndex, RESTORED_REFRESH_INTERVAL)) {
            refreshRelaxActions.inc();
            LOG.info("Coordinator DEMOTE {} -> {}: restored refresh_interval={} on '{}' ({} ms)",
                    previous, next, RESTORED_REFRESH_INTERVAL, oldIndex, System.currentTimeMillis() - t2);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator DEMOTE {} -> {}: restore refresh_interval on '{}' failed", previous, next, oldIndex);
        }
    }

    /**
     * Change into DETAILED: set the refresh interval of the current write index to
     * {@value #RELAXED_REFRESH_INTERVAL}. The next change out of DETAILED sets it back to
     * {@value #RESTORED_REFRESH_INTERVAL}.
     *
     * <p>The write index is looked up first, because a settings call through the alias would change every
     * index behind it, also the closed ones. If the write index cannot be found, the step is skipped and
     * the alias is not used instead.
     *
     * <p>The index name is remembered, so that {@link #reassertRelaxIfWriteIndexChanged()} can see a later
     * rollover and set the interval on the new index.
     */
    private void promote(ProvenanceLevel previous, ProvenanceLevel next) {
        long t0 = System.currentTimeMillis();
        lastRelaxCheckMillis = t0; // this lookup counts as the first check of the write index
        String writeIndex = client.resolveWriteIndex(detailedAlias);
        if (writeIndex == null) {
            actionFailures.inc();
            LOG.warn("Coordinator PROMOTE {} -> {}: could not resolve write index of '{}'; skipping refresh relax",
                    previous, next, detailedAlias);
            return;
        }
        if (client.putRefreshInterval(writeIndex, RELAXED_REFRESH_INTERVAL)) {
            refreshRelaxActions.inc();
            relaxedWriteIndex = writeIndex;
            LOG.info("Coordinator PROMOTE {} -> {}: relaxed refresh_interval={} on hot write index '{}' ({} ms)",
                    previous, next, RELAXED_REFRESH_INTERVAL, writeIndex, System.currentTimeMillis() - t0);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator PROMOTE {} -> {}: relax refresh_interval on '{}' failed", previous, next, writeIndex);
        }
    }

    /**
     * Keep the refresh interval at {@value #RELAXED_REFRESH_INTERVAL} on the index that the detailed alias
     * writes to, for as long as the level is DETAILED. Called on every control heartbeat (see the class
     * Javadoc). After a rollover the new index starts with the {@code 1s} of its template, so the interval
     * must be set again.
     *
     * <p>The cost is small: at most one {@code GET /_alias/<alias>} per
     * {@code storage.coordinator.refresh.recheck.interval.ms}, and a settings request only when the write
     * index differs from {@link #relaxedWriteIndex}.
     *
     * <p>Does nothing when {@link #refreshRelaxEnabled} is false.
     */
    private void reassertRelaxIfWriteIndexChanged() {
        if (!enabled || !refreshRelaxEnabled) {
            return; // disabled completely, or refresh interval changes switched off
        }
        if (lastLevel != ProvenanceLevel.DETAILED) {
            return; // nothing is writing detailed provenance, so there is no hot generation to relax
        }

        long now = System.currentTimeMillis();
        if (lastRelaxCheckMillis != 0L && now - lastRelaxCheckMillis < relaxRecheckIntervalMs) {
            return;
        }
        lastRelaxCheckMillis = now;

        String writeIndex = client.resolveWriteIndex(detailedAlias);
        if (writeIndex == null) {
            actionFailures.inc();
            LOG.warn("Coordinator RELAX RE-ASSERT: could not resolve write index of '{}'; relax left unasserted",
                    detailedAlias);
            return;
        }
        if (writeIndex.equals(relaxedWriteIndex)) {
            return; // same generation we already relaxed; nothing drifted
        }

        String previousIndex = relaxedWriteIndex == null ? "(none)" : relaxedWriteIndex;
        long t0 = System.currentTimeMillis();
        if (client.putRefreshInterval(writeIndex, RELAXED_REFRESH_INTERVAL)) {
            refreshRelaxActions.inc();
            relaxedWriteIndex = writeIndex;
            LOG.info("Coordinator RELAX RE-ASSERT: write index of '{}' moved {} -> '{}' while DETAILED; relaxed refresh_interval={} ({} ms)",
                    detailedAlias, previousIndex, writeIndex, RELAXED_REFRESH_INTERVAL,
                    System.currentTimeMillis() - t0);
        } else {
            actionFailures.inc();
            LOG.warn("Coordinator RELAX RE-ASSERT: relax refresh_interval on '{}' failed (was '{}')",
                    writeIndex, previousIndex);
        }
    }
}
