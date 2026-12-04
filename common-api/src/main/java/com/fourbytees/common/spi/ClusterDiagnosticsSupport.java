package com.fourbytees.common.spi;

import java.util.List;
import java.util.Map;

/**
 * Optional backend extension SPI exposing distributed partition readiness and cluster topology
 * diagnostics without coupling {@code worker} to a specific index backend implementation.
 */
public interface ClusterDiagnosticsSupport {

    record ReadinessStatus(
            boolean ready,
            boolean hazelcastRunning,
            boolean partitionTableInitialized,
            boolean localMemberSafe,
            boolean clusterSafe,
            int localPartitions,
            int totalPartitions,
            long partitionLostCount,
            List<String> reasons
    ) {}

    ReadinessStatus checkReadinessStatus();

    int backupCount();

    Map<String, Integer> primaryPartitionsByMember();

    Map<String, Object> clusterTopologySnapshot();

    Map<String, Object> snapshot();
}
