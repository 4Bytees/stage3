package com.fourbytees.index.hazelcast;

import com.fourbytees.common.spi.ClusterDiagnosticsSupport;
import com.fourbytees.common.spi.Coordination;
import com.hazelcast.core.HazelcastInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Facade coordinating Design B diagnostics across four focused collaborators:
 * {@link HazelcastMetricsRegistry}, {@link HazelcastPartitionListener},
 * {@link HazelcastReadinessEvaluator}, and {@link HazelcastTopologyInspector}.
 */
public final class HazelcastIndexDiagnostics implements ClusterDiagnosticsSupport {
    private static final Logger log = LoggerFactory.getLogger(HazelcastIndexDiagnostics.class);

    public record ReadinessReport(
            boolean ready,
            boolean hazelcastRunning,
            boolean partitionTableInitialized,
            boolean localMemberSafe,
            boolean clusterSafe,
            int clusterSize,
            int minClusterMembers,
            int localPartitions,
            int totalPartitions,
            int unassignedPartitions,
            long partitionLostCount,
            long criticalPartitionLostCount,
            List<String> reasons
    ) {}

    private final String nodeId;
    private final Coordination coordination;
    private final HazelcastIndexStore store;
    private final HazelcastIndexConfig config;
    private final HazelcastMetricsRegistry metrics;
    private final HazelcastPartitionListener partitionListener;
    private final HazelcastReadinessEvaluator readinessEvaluator;
    private final HazelcastTopologyInspector topologyInspector;

    public HazelcastIndexDiagnostics(String nodeId, HazelcastInstance hazelcast, Coordination coordination,
                                     HazelcastIndexStore store, HazelcastIndexConfig config) {
        this.nodeId = nodeId;
        this.coordination = coordination;
        this.store = store;
        this.config = config;
        this.metrics = new HazelcastMetricsRegistry();
        this.partitionListener = new HazelcastPartitionListener(nodeId, hazelcast, config, store::rebuildEpoch);
        this.readinessEvaluator = new HazelcastReadinessEvaluator(hazelcast, config, partitionListener);
        this.topologyInspector = new HazelcastTopologyInspector(hazelcast, config);
    }

    public void recordTermLookup(boolean localPartition, long latencyNs) {
        metrics.recordTermLookup(localPartition, latencyNs);
    }

    public void recordBookMutations(Collection<MutationReceipt> receipts) {
        metrics.recordBookMutations(receipts);
    }

    public void clearCriticalLossOnRebuild() {
        partitionListener.clearCriticalLossOnRebuild();
    }

    public int backupCount() { return config.backupCount(); }
    public long localReads() { return metrics.localReads(); }
    public long remoteReads() { return metrics.remoteReads(); }
    public double remoteReadRatio() { return metrics.remoteReadRatio(); }
    public long migrationCount() { return partitionListener.migrationCount(); }
    public long migratedReplicasCount() { return partitionListener.migratedReplicasCount(); }
    public long lastRebalanceDurationMs() { return partitionListener.lastRebalanceDurationMs(); }
    public long partitionLostCount() { return partitionListener.partitionLostCount(); }
    public long backupPromotionsCount() { return partitionListener.backupPromotionsCount(); }
    public long criticalPartitionLostCount() { return partitionListener.criticalPartitionLostCount(); }

    public ReadinessReport checkReadiness() {
        return readinessEvaluator.evaluate();
    }

    @Override
    public ReadinessStatus checkReadinessStatus() {
        ReadinessReport pr = checkReadiness();
        return new ReadinessStatus(
                pr.ready(),
                pr.hazelcastRunning(),
                pr.partitionTableInitialized(),
                pr.localMemberSafe(),
                pr.clusterSafe(),
                pr.localPartitions(),
                pr.totalPartitions(),
                pr.partitionLostCount(),
                pr.reasons()
        );
    }

    @Override
    public Map<String, Integer> primaryPartitionsByMember() {
        return topologyInspector.primaryPartitionsByMember();
    }

    @Override
    public Map<String, Object> clusterTopologySnapshot() {
        return topologyInspector.clusterTopologySnapshot();
    }

    @Override
    public Map<String, Object> snapshot() {
        ReadinessReport readiness = checkReadiness();
        Map<String, Integer> byMember = primaryPartitionsByMember();

        Map<String, Object> partitions = new LinkedHashMap<>();
        partitions.put("totalPartitions", readiness.totalPartitions());
        partitions.put("localPartitions", readiness.localPartitions());
        partitions.put("unassignedPartitions", readiness.unassignedPartitions());
        partitions.put("primaryPartitionsByMember", byMember);
        partitions.put("localMemberSafe", readiness.localMemberSafe());
        partitions.put("clusterSafe", readiness.clusterSafe());

        Map<String, Object> reads = metrics.readsSnapshot();
        Map<String, Object> rebalance = partitionListener.rebalanceSnapshot();
        Map<String, Long> ownerMutations = metrics.mutationsByOwnerNodeSnapshot();
        Map<String, Object> writes = metrics.writesSnapshot(ownerMutations);

        long version = readiness.hazelcastRunning() ? safeIndexVersion() : -1L;
        long activeGen = -1L;
        int booksIndexed = 0;
        int termsIndexed = 0;
        double estimatedSizeMb = 0.0;
        long localOwnedMem = 0L;
        long localBackupMem = 0L;
        if (readiness.hazelcastRunning()) {
            try {
                activeGen = store.activeGeneration();
                booksIndexed = store.booksCount();
                termsIndexed = store.termsCount();
                estimatedSizeMb = HazelcastMetricsRegistry.round2(store.sizeMb());
                localOwnedMem = store.localOwnedMemoryBytes();
                localBackupMem = store.localBackupMemoryBytes();
            } catch (RuntimeException e) {
                log.debug("Could not read store stats during snapshot (instance shutting down?): {}", e.toString());
            }
        }

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("backend", HazelcastIndexBackendFactory.NAME);
        root.put("nodeId", nodeId);
        root.put("ready", readiness.ready());
        root.put("backupCount", config.backupCount());
        root.put("activeGeneration", activeGen);
        root.put("indexVersion", version);
        root.put("booksIndexed", booksIndexed);
        root.put("termsIndexed", termsIndexed);
        root.put("estimatedSizeMb", estimatedSizeMb);
        root.put("localOwnedMemoryBytes", localOwnedMem);
        root.put("localBackupMemoryBytes", localBackupMem);
        root.put("localPartitions", readiness.localPartitions());
        root.put("totalPartitions", readiness.totalPartitions());
        root.put("partitionsByMember", byMember);
        root.put("localReads", metrics.localReads());
        root.put("remoteReads", metrics.remoteReads());
        root.put("remoteReadRatio", metrics.remoteReadRatio());
        root.put("avgLookupLatencyMs", metrics.avgLookupLatencyMs());
        root.put("migrationCount", partitionListener.migrationCount());
        root.put("lastRebalanceDurationMs", partitionListener.lastRebalanceDurationMs());
        root.put("partitionLostCount", partitionListener.partitionLostCount());
        root.put("mutationsByOwnerNode", ownerMutations);
        root.put("partitions", partitions);
        root.put("reads", reads);
        root.put("rebalance", rebalance);
        root.put("writes", writes);
        if (!readiness.reasons().isEmpty()) {
            root.put("reasons", readiness.reasons());
        }
        return root;
    }

    private long safeIndexVersion() {
        try {
            return coordination.indexVersion().current();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    public void close() {
        partitionListener.close();
    }

    void handlePartitionLost(int partitionId, int lostBackupCount, boolean allReplicasLost, Object source) {
        partitionListener.handlePartitionLost(partitionId, lostBackupCount, allReplicasLost, source);
    }
}
