package com.fourbytees.index.hazelcast;

import com.fourbytees.common.config.Env;

/**
 * Runtime settings for Design B (distributed in-memory inverted index on Hazelcast).
 *
 * <p>Backups are synchronous ({@code backupCount >= 1}, {@code asyncBackupCount = 0}) so a node failure
 * within the configured backup budget causes zero data loss without relying on the CP subsystem.</p>
 */
public record HazelcastIndexConfig(
        String mapPrefix,
        int backupCount,
        int minClusterMembers,
        boolean requireClusterSafe,
        boolean failReadyOnPartitionLoss
) {
    public static final String DEFAULT_MAP_PREFIX = "hz-idx";

    public HazelcastIndexConfig {
        if (mapPrefix == null || mapPrefix.isBlank()) {
            mapPrefix = DEFAULT_MAP_PREFIX;
        } else {
            mapPrefix = mapPrefix.trim();
        }
        if (backupCount < 1) {
            throw new IllegalArgumentException("HZ_INDEX_BACKUP_COUNT must be >= 1 for fault tolerance, got: " + backupCount);
        }
        if (minClusterMembers < 1) {
            throw new IllegalArgumentException("HZ_INDEX_MIN_MEMBERS must be >= 1, got: " + minClusterMembers);
        }
    }

    public static HazelcastIndexConfig fromEnv() {
        int clusterBackupDefault = Math.max(1, Env.getInt("HZ_BACKUP_COUNT", 1));
        int backupCount = Math.max(1, Env.getInt("HZ_INDEX_BACKUP_COUNT", clusterBackupDefault));
        int minMembers = Math.max(1, Env.getInt("HZ_INDEX_MIN_MEMBERS", 1));
        boolean requireClusterSafe = Env.getBool("HZ_INDEX_REQUIRE_CLUSTER_SAFE", true);
        boolean failOnLoss = Env.getBool("HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS", true);
        String prefix = Env.get("HZ_INDEX_MAP_PREFIX", DEFAULT_MAP_PREFIX);
        return new HazelcastIndexConfig(prefix, backupCount, minMembers, requireClusterSafe, failOnLoss);
    }
}
