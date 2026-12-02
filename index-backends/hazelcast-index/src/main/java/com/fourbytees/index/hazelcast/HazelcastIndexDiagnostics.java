package com.fourbytees.index.hazelcast;

import com.fourbytees.common.spi.Coordination;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.internal.partition.InternalPartition;
import com.hazelcast.internal.partition.InternalPartitionService;
import com.hazelcast.internal.partition.PartitionReplica;
import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.MigrationState;
import com.hazelcast.partition.Partition;
import com.hazelcast.partition.PartitionLostEvent;
import com.hazelcast.partition.PartitionLostListener;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.partition.ReplicaMigrationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Partition telemetry, rebalance/partition-loss listeners, local-vs-remote lookup counters,
 * and partition-aware readiness evaluation for Design B.
 */
public final class HazelcastIndexDiagnostics {
    private static final Logger log = LoggerFactory.getLogger(HazelcastIndexDiagnostics.class);
    private static final int MAX_REBALANCE_HISTORY = 25;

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
    private final HazelcastInstance hazelcast;
    private final Coordination coordination;
    private final HazelcastIndexStore store;
    private final HazelcastIndexConfig config;

    private final AtomicLong localReads = new AtomicLong();
    private final AtomicLong remoteReads = new AtomicLong();
    private final AtomicLong totalLookupLatencyNs = new AtomicLong();
    private final AtomicLong lastLookupLatencyNs = new AtomicLong();
    private final AtomicLong maxLookupLatencyNs = new AtomicLong();

    private final AtomicBoolean rebalanceInProgress = new AtomicBoolean(false);
    private volatile long activeMigrationStartNano = 0L;
    private volatile Instant activeMigrationStartedAt = null;
    private final AtomicLong migrationCount = new AtomicLong();
    private final AtomicLong migratedReplicasCount = new AtomicLong();
    private final AtomicLong primaryMigrationsCount = new AtomicLong();
    private final AtomicLong failedMigrationsCount = new AtomicLong();
    private final AtomicLong lastRebalanceDurationMs = new AtomicLong(0L);
    private final AtomicLong totalRebalanceDurationMs = new AtomicLong(0L);
    private final AtomicLong backupPromotionsCount = new AtomicLong();
    private final AtomicLong partitionLostCount = new AtomicLong();
    private final AtomicLong criticalPartitionLostCount = new AtomicLong();
    private final Deque<Map<String, Object>> rebalanceHistory = new ConcurrentLinkedDeque<>();

    private final AtomicLong booksIndexedFromThisNode = new AtomicLong();
    private final ConcurrentHashMap<String, AtomicLong> mutationsByOwnerNode = new ConcurrentHashMap<>();

    private final UUID migrationListenerId;
    private final UUID partitionLostListenerId;

    public HazelcastIndexDiagnostics(String nodeId, HazelcastInstance hazelcast, Coordination coordination,
                                     HazelcastIndexStore store, HazelcastIndexConfig config) {
        this.nodeId = nodeId;
        this.hazelcast = hazelcast;
        this.coordination = coordination;
        this.store = store;
        this.config = config;

        PartitionService ps = hazelcast.getPartitionService();
        this.migrationListenerId = ps.addMigrationListener(new IndexMigrationListener());
        this.partitionLostListenerId = ps.addPartitionLostListener(new IndexPartitionLostListener());
    }

    public void recordTermLookup(boolean localPartition, long latencyNs) {
        if (localPartition) {
            localReads.incrementAndGet();
        } else {
            remoteReads.incrementAndGet();
        }
        long clamped = Math.max(0L, latencyNs);
        totalLookupLatencyNs.addAndGet(clamped);
        lastLookupLatencyNs.set(clamped);
        maxLookupLatencyNs.accumulateAndGet(clamped, Math::max);
    }

    public void recordBookMutations(Collection<MutationReceipt> receipts) {
        booksIndexedFromThisNode.incrementAndGet();
        for (MutationReceipt r : receipts) {
            if (r != null && r.ownerNodeId() != null) {
                mutationsByOwnerNode.computeIfAbsent(r.ownerNodeId(), k -> new AtomicLong()).incrementAndGet();
            }
        }
    }

    public void clearCriticalLossOnRebuild() {
        criticalPartitionLostCount.set(0L);
    }

    public int backupCount() {
        return config.backupCount();
    }

    public long localReads() {
        return localReads.get();
    }

    public long remoteReads() {
        return remoteReads.get();
    }

    public double remoteReadRatio() {
        long local = localReads.get();
        long remote = remoteReads.get();
        long total = local + remote;
        return total == 0L ? 0.0 : round4((double) remote / total);
    }

    public long migrationCount() {
        return migrationCount.get();
    }

    public long migratedReplicasCount() {
        return migratedReplicasCount.get();
    }

    public long lastRebalanceDurationMs() {
        return lastRebalanceDurationMs.get();
    }

    public long partitionLostCount() {
        return partitionLostCount.get();
    }

    public long backupPromotionsCount() {
        return backupPromotionsCount.get();
    }

    public long criticalPartitionLostCount() {
        return criticalPartitionLostCount.get();
    }

    public ReadinessReport checkReadiness() {
        List<String> reasons = new ArrayList<>();
        boolean running;
        try {
            running = hazelcast != null && hazelcast.getLifecycleService().isRunning();
        } catch (RuntimeException e) {
            running = false;
        }
        if (!running) {
            reasons.add("Hazelcast instance is not running");
            return new ReadinessReport(false, false, false, false, false,
                    0, config.minClusterMembers(), 0, 0, 0,
                    partitionLostCount.get(), criticalPartitionLostCount.get(), reasons);
        }

        try {
            int clusterSize = hazelcast.getCluster().getMembers().size();
            if (clusterSize < config.minClusterMembers()) {
                reasons.add("cluster size " + clusterSize + " is below minClusterMembers " + config.minClusterMembers());
            }

            PartitionService ps = hazelcast.getPartitionService();
            Set<Partition> partitions = ps.getPartitions();
            int total = partitions.size();
            int local = 0;
            int unassigned = 0;
            for (Partition p : partitions) {
                Member owner = p.getOwner();
                if (owner == null) {
                    unassigned++;
                } else if (owner.localMember()) {
                    local++;
                }
            }
            boolean tableInit = total > 0 && unassigned == 0;
            if (!tableInit) {
                reasons.add("partition table not fully assigned (total=" + total + ", unassigned=" + unassigned + ")");
            }

            boolean localSafe;
            try {
                localSafe = ps.isLocalMemberSafe();
            } catch (RuntimeException e) {
                localSafe = false;
            }
            if (!localSafe) {
                reasons.add("local Hazelcast member is not yet partition-safe (rebalance in flight)");
            }

            boolean clusterSafe;
            try {
                clusterSafe = ps.isClusterSafe();
            } catch (RuntimeException e) {
                clusterSafe = false;
            }
            if (config.requireClusterSafe() && !clusterSafe) {
                reasons.add("Hazelcast cluster is not yet partition-safe (rebalance in flight)");
            }

            long criticalLost = criticalPartitionLostCount.get();
            if (config.failReadyOnPartitionLoss() && criticalLost > 0) {
                reasons.add("critical partition loss detected (" + criticalLost + " unrecovered events)");
            }

            boolean ready = reasons.isEmpty();
            return new ReadinessReport(
                    ready, true, tableInit, localSafe, clusterSafe,
                    clusterSize, config.minClusterMembers(), local, total, unassigned,
                    partitionLostCount.get(), criticalLost, reasons
            );
        } catch (RuntimeException e) {
            reasons.add("partition readiness check failed: " + e.getMessage());
            return new ReadinessReport(false, false, false, false, false,
                    0, config.minClusterMembers(), 0, 0, 0,
                    partitionLostCount.get(), criticalPartitionLostCount.get(), reasons);
        }
    }

    public Map<String, Integer> primaryPartitionsByMember() {
        Map<String, Integer> counts = new TreeMap<>();
        try {
            if (!hazelcast.getLifecycleService().isRunning()) {
                return counts;
            }
            for (Member member : hazelcast.getCluster().getMembers()) {
                counts.put(memberLabel(member), 0);
            }
            for (Partition partition : hazelcast.getPartitionService().getPartitions()) {
                Member owner = partition.getOwner();
                if (owner != null) {
                    counts.merge(memberLabel(owner), 1, Integer::sum);
                }
            }
        } catch (RuntimeException e) {
            log.debug("Could not read primary partition distribution (instance shutting down?): {}", e.toString());
        }
        return counts;
    }

    public Map<String, Object> clusterTopologySnapshot() {
        Map<String, Map<String, Object>> memberDetails = new LinkedHashMap<>();
        for (Member member : hazelcast.getCluster().getMembers()) {
            String uuid = member.getUuid().toString();
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("uuid", uuid);
            details.put("address", member.getAddress().toString());
            details.put("local", member.localMember());
            details.put("partition_count", 0);
            details.put("backup_count", 0);
            memberDetails.put(uuid, details);
        }

        HazelcastInstanceImpl instance = embeddedInstance();
        if (instance != null) {
            InternalPartitionService partitionService = instance.node.getPartitionService();
            for (int partitionId = 0; partitionId < partitionService.getPartitionCount(); partitionId++) {
                InternalPartition partition = partitionService.getPartition(partitionId);
                PartitionReplica owner = partition.getReplica(0);
                incrementReplicaCount(memberDetails, owner, "partition_count");
                for (int replicaIndex = 1; replicaIndex <= config.backupCount(); replicaIndex++) {
                    incrementReplicaCount(memberDetails, partition.getReplica(replicaIndex), "backup_count");
                }
            }
        } else {
            throw new IllegalStateException("Partition replica diagnostics require an embedded Hazelcast member");
        }

        List<Map<String, Object>> memberList = new ArrayList<>(memberDetails.values());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("members", memberList);
        result.put("partition_count", memberList.stream()
                .mapToInt(member -> ((Number) member.get("partition_count")).intValue()).sum());
        result.put("backup_count", memberList.stream()
                .mapToInt(member -> ((Number) member.get("backup_count")).intValue()).sum());
        result.put("configured_backup_count", config.backupCount());

        int cpMemberCount = 0;
        String cpError = null;
        int configuredCpMembers = hazelcast.getConfig().getCPSubsystemConfig().getCPMemberCount();
        if (configuredCpMembers > 0) {
            try {
                cpMemberCount = hazelcast.getCPSubsystem().getCPSubsystemManagementService()
                        .getCPMembers().toCompletableFuture().get(2, TimeUnit.SECONDS).size();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cpMemberCount = -1;
                cpError = "Interrupted while reading CP members";
            } catch (java.util.concurrent.ExecutionException | TimeoutException | RuntimeException e) {
                cpMemberCount = -1;
                cpError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            }
        }
        result.put("cp_member_count", cpMemberCount);
        result.put("configured_cp_member_count", configuredCpMembers);
        if (cpError != null) {
            result.put("cp_member_count_error", cpError);
        }
        return result;
    }

    private HazelcastInstanceImpl embeddedInstance() {
        if (hazelcast instanceof HazelcastInstanceImpl instance) {
            return instance;
        }
        if (hazelcast instanceof HazelcastInstanceProxy proxy) {
            return proxy.getOriginal();
        }
        return null;
    }

    private static void incrementReplicaCount(Map<String, Map<String, Object>> members,
                                              PartitionReplica replica, String field) {
        if (replica == null || replica.uuid() == null) {
            return;
        }
        Map<String, Object> details = members.get(replica.uuid().toString());
        if (details != null) {
            details.put(field, ((Number) details.get(field)).intValue() + 1);
        }
    }

    public Map<String, Object> snapshot() {
        ReadinessReport readiness = checkReadiness();
        long local = localReads.get();
        long remote = remoteReads.get();
        long totalReads = local + remote;
        double ratio = totalReads == 0L ? 0.0 : round4((double) remote / totalReads);
        double avgLatencyMs = totalReads == 0L
                ? 0.0
                : round4((totalLookupLatencyNs.get() / 1_000_000.0) / totalReads);
        double lastLatencyMs = round4(lastLookupLatencyNs.get() / 1_000_000.0);
        double maxLatencyMs = round4(maxLookupLatencyNs.get() / 1_000_000.0);

        Map<String, Integer> byMember = primaryPartitionsByMember();

        Map<String, Object> partitions = new LinkedHashMap<>();
        partitions.put("totalPartitions", readiness.totalPartitions());
        partitions.put("localPartitions", readiness.localPartitions());
        partitions.put("unassignedPartitions", readiness.unassignedPartitions());
        partitions.put("primaryPartitionsByMember", byMember);
        partitions.put("localMemberSafe", readiness.localMemberSafe());
        partitions.put("clusterSafe", readiness.clusterSafe());

        Map<String, Object> reads = new LinkedHashMap<>();
        reads.put("localReads", local);
        reads.put("remoteReads", remote);
        reads.put("totalReads", totalReads);
        reads.put("remoteReadRatio", ratio);
        reads.put("remoteReadPercent", round2(ratio * 100.0));
        reads.put("avgLookupLatencyMs", avgLatencyMs);
        reads.put("lastLookupLatencyMs", lastLatencyMs);
        reads.put("maxLookupLatencyMs", maxLatencyMs);

        Map<String, Object> rebalance = new LinkedHashMap<>();
        rebalance.put("rebalanceInProgress", rebalanceInProgress.get());
        rebalance.put("migrationCount", migrationCount.get());
        rebalance.put("migratedReplicasCount", migratedReplicasCount.get());
        rebalance.put("primaryMigrationsCount", primaryMigrationsCount.get());
        rebalance.put("failedMigrationsCount", failedMigrationsCount.get());
        rebalance.put("lastRebalanceDurationMs", lastRebalanceDurationMs.get());
        rebalance.put("totalRebalanceDurationMs", totalRebalanceDurationMs.get());
        rebalance.put("backupPromotionsCount", backupPromotionsCount.get());
        rebalance.put("partitionLostCount", partitionLostCount.get());
        rebalance.put("criticalPartitionLostCount", criticalPartitionLostCount.get());
        rebalance.put("history", new ArrayList<>(rebalanceHistory));

        Map<String, Long> ownerMutations = new TreeMap<>();
        mutationsByOwnerNode.forEach((k, v) -> ownerMutations.put(k, v.get()));
        Map<String, Object> writes = new LinkedHashMap<>();
        writes.put("booksIndexedFromThisNode", booksIndexedFromThisNode.get());
        writes.put("mutationsByOwnerNode", ownerMutations);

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
                estimatedSizeMb = round2(store.sizeMb());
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
        root.put("localReads", local);
        root.put("remoteReads", remote);
        root.put("remoteReadRatio", ratio);
        root.put("avgLookupLatencyMs", avgLatencyMs);
        root.put("migrationCount", migrationCount.get());
        root.put("lastRebalanceDurationMs", lastRebalanceDurationMs.get());
        root.put("partitionLostCount", partitionLostCount.get());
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

    private static String memberLabel(Member member) {
        String attr = member.getAttribute("nodeId");
        return (attr != null && !attr.isBlank()) ? attr : member.getUuid().toString();
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static double round4(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }

    public void close() {
        if (!hazelcast.getLifecycleService().isRunning()) {
            return;
        }
        try {
            PartitionService ps = hazelcast.getPartitionService();
            if (migrationListenerId != null) {
                ps.removeMigrationListener(migrationListenerId);
            }
            if (partitionLostListenerId != null) {
                ps.removePartitionLostListener(partitionLostListenerId);
            }
        } catch (RuntimeException ignored) {
            // Hazelcast already shutting down
        }
    }

    private final class IndexMigrationListener implements MigrationListener {
        @Override
        public void migrationStarted(MigrationState state) {
            rebalanceInProgress.set(true);
            activeMigrationStartNano = System.nanoTime();
            activeMigrationStartedAt = Instant.now();
            log.info("HZ_REBALANCE_STARTED node={} plannedMigrations={} startEpochMs={}",
                    nodeId, state.getPlannedMigrations(), state.getStartTime());
        }

        @Override
        public void migrationFinished(MigrationState state) {
            long startNano = activeMigrationStartNano;
            long wallMs = startNano > 0 ? Math.max(0L, (System.nanoTime() - startNano) / 1_000_000L) : 0L;
            long durationMs = Math.max(state.getTotalElapsedTime(), wallMs);
            Instant startedAt = activeMigrationStartedAt;
            Instant finishedAt = Instant.now();

            rebalanceInProgress.set(false);
            long cycle = migrationCount.incrementAndGet();
            lastRebalanceDurationMs.set(durationMs);
            totalRebalanceDurationMs.addAndGet(durationMs);

            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("cycle", cycle);
            entry.put("startedAt", startedAt != null ? startedAt.toString() : Instant.ofEpochMilli(state.getStartTime()).toString());
            entry.put("finishedAt", finishedAt.toString());
            entry.put("plannedMigrations", state.getPlannedMigrations());
            entry.put("completedMigrations", state.getCompletedMigrations());
            entry.put("remainingMigrations", state.getRemainingMigrations());
            entry.put("durationMs", durationMs);
            rebalanceHistory.addLast(entry);
            while (rebalanceHistory.size() > MAX_REBALANCE_HISTORY) {
                rebalanceHistory.pollFirst();
            }

            log.info("HZ_REBALANCE_FINISHED node={} cycle={} completed={}/{} durationMs={} partitionLostCount={}",
                    nodeId, cycle, state.getCompletedMigrations(), state.getPlannedMigrations(),
                    durationMs, partitionLostCount.get());
        }

        @Override
        public void replicaMigrationCompleted(ReplicaMigrationEvent event) {
            migratedReplicasCount.incrementAndGet();
            if (event.getReplicaIndex() == 0) {
                primaryMigrationsCount.incrementAndGet();
            }
        }

        @Override
        public void replicaMigrationFailed(ReplicaMigrationEvent event) {
            long failed = failedMigrationsCount.incrementAndGet();
            log.warn("HZ_REPLICA_MIGRATION_FAILED node={} partitionId={} replicaIndex={} source={} dest={} totalFailed={}",
                    nodeId, event.getPartitionId(), event.getReplicaIndex(),
                    event.getSource(), event.getDestination(), failed);
        }
    }

    void handlePartitionLost(int partitionId, int lostBackupCount, boolean allReplicasLost, Object source) {
        // In Hazelcast, PartitionLostEvent fires whenever replica 0..lostBackupCount disappears.
        // Like MapPartitionAwareService, actual data loss for maps with backupCount=B only occurs
        // when lostBackupCount >= B (or allReplicasInPartitionLost() == true). When lostBackupCount < B,
        // a synchronous backup replica survived and was promoted to primary with zero data loss.
        boolean dataLost = allReplicasLost || lostBackupCount >= config.backupCount();
        if (!dataLost) {
            long promoted = backupPromotionsCount.incrementAndGet();
            log.info("HZ_BACKUP_PROMOTED node={} partitionId={} lostReplicaIndex={} configuredBackups={} totalPromoted={}",
                    nodeId, partitionId, lostBackupCount, config.backupCount(), promoted);
            return;
        }
        long totalLost = partitionLostCount.incrementAndGet();
        criticalPartitionLostCount.incrementAndGet();
        log.error("HZ_PARTITION_LOST node={} partitionId={} lostBackupCount={} configuredBackups={} allReplicasLost={} source={} totalLost={}",
                nodeId, partitionId, lostBackupCount, config.backupCount(), allReplicasLost, source, totalLost);
    }

    private final class IndexPartitionLostListener implements PartitionLostListener {
        @Override
        public void partitionLost(PartitionLostEvent event) {
            handlePartitionLost(event.getPartitionId(), event.getLostBackupCount(),
                    event.allReplicasInPartitionLost(), event.getEventSource());
        }
    }
}
