package com.fourbytees.index.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.internal.partition.InternalPartition;
import com.hazelcast.internal.partition.InternalPartitionService;
import com.hazelcast.internal.partition.PartitionReplica;
import com.hazelcast.partition.Partition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Inspects embedded Hazelcast cluster membership, primary/backup partition distribution,
 * and optional CP Subsystem state. Isolates internal Hazelcast API access to a single class.
 */
final class HazelcastTopologyInspector {
    private static final Logger log = LoggerFactory.getLogger(HazelcastTopologyInspector.class);

    private final HazelcastInstance hazelcast;
    private final HazelcastIndexConfig config;

    HazelcastTopologyInspector(HazelcastInstance hazelcast, HazelcastIndexConfig config) {
        this.hazelcast = hazelcast;
        this.config = config;
    }

    Map<String, Integer> primaryPartitionsByMember() {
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

    Map<String, Object> clusterTopologySnapshot() {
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
        if (instance == null) {
            throw new IllegalStateException("Partition replica diagnostics require an embedded Hazelcast member");
        }
        InternalPartitionService partitionService = instance.node.getPartitionService();
        for (int partitionId = 0; partitionId < partitionService.getPartitionCount(); partitionId++) {
            InternalPartition partition = partitionService.getPartition(partitionId);
            PartitionReplica owner = partition.getReplica(0);
            incrementReplicaCount(memberDetails, owner, "partition_count");
            for (int replicaIndex = 1; replicaIndex <= config.backupCount(); replicaIndex++) {
                incrementReplicaCount(memberDetails, partition.getReplica(replicaIndex), "backup_count");
            }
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

    private static String memberLabel(Member member) {
        String attr = member.getAttribute("nodeId");
        return (attr != null && !attr.isBlank()) ? attr : member.getUuid().toString();
    }
}
