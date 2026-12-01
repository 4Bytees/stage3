package com.fourbytees.index.hazelcast;

import com.fourbytees.common.coord.hz.HazelcastCoordination;
import com.fourbytees.common.coord.hz.HazelcastNode;
import com.fourbytees.common.coord.hz.HazelcastSettings;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.IndexBackend;
import com.hazelcast.core.HazelcastInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Helper for creating isolated embedded Hazelcast clusters in tests without port or cluster-name collisions.
 */
final class HazelcastTestCluster implements AutoCloseable {
    final String clusterName;
    final List<HazelcastInstance> instances = new ArrayList<>();
    final List<HazelcastCoordination> coordinations = new ArrayList<>();
    final List<IndexBackend> backends = new ArrayList<>();
    private final HazelcastIndexConfig indexConfig;
    private final int basePort;
    private final int backupCount;

    HazelcastTestCluster(int memberCount, int backupCount) {
        this(memberCount, backupCount, 1);
    }

    HazelcastTestCluster(int memberCount, int backupCount, int minClusterMembers) {
        this.clusterName = "test-hz-b-" + UUID.randomUUID().toString().substring(0, 8);
        this.backupCount = backupCount;
        this.basePort = 15700 + Math.abs(clusterName.hashCode() % 3000);
        this.indexConfig = new HazelcastIndexConfig("hz-idx", backupCount, minClusterMembers, true, true);

        List<String> seeds = new ArrayList<>();
        for (int i = 0; i < memberCount; i++) {
            seeds.add("127.0.0.1:" + (basePort + i));
        }

        HazelcastIndexBackendFactory factory = new HazelcastIndexBackendFactory();
        for (int i = 0; i < memberCount; i++) {
            String nodeId = "node-" + (i + 1);
            HazelcastSettings settings = new HazelcastSettings(
                    clusterName,
                    nodeId,
                    basePort + i,
                    true,
                    seeds,
                    "tcp",
                    "127.0.0.1",
                    "127.0.0.1:" + (basePort + i),
                    backupCount,
                    1,
                    5,
                    0,
                    5_000
            );
            HazelcastInstance hz = HazelcastNode.start(settings);
            HazelcastCoordination coord = new HazelcastCoordination(hz);
            IndexBackend backend = factory.create(new BackendContext(nodeId, coord, hz), indexConfig);
            instances.add(hz);
            coordinations.add(coord);
            backends.add(backend);
        }
        awaitClusterFormed(memberCount);
    }

    private void awaitClusterFormed(int expectedMembers) {
        long deadline = System.currentTimeMillis() + 15_000L;
        while (System.currentTimeMillis() < deadline) {
            boolean allReady = true;
            for (int i = 0; i < instances.size(); i++) {
                HazelcastInstance hz = instances.get(i);
                if (hz.getCluster().getMembers().size() < expectedMembers
                        || !hz.getPartitionService().isClusterSafe()
                        || !hz.getPartitionService().isLocalMemberSafe()) {
                    allReady = false;
                    break;
                }
            }
            if (allReady) {
                return;
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    static String alphaToken(String prefix, int n) {
        char c1 = (char) ('a' + ((n / (26 * 26)) % 26));
        char c2 = (char) ('a' + ((n / 26) % 26));
        char c3 = (char) ('a' + (n % 26));
        return prefix + c1 + c2 + c3;
    }

    HazelcastIndexDiagnostics diagnostics(int index) {
        return backends.get(index).extension(HazelcastIndexDiagnostics.class)
                .map(HazelcastIndexDiagnostics.class::cast)
                .orElseThrow();
    }

    HazelcastIndexWriter writer(int index) {
        return backends.get(index).extension(HazelcastIndexWriter.class)
                .map(HazelcastIndexWriter.class::cast)
                .orElseThrow();
    }

    HazelcastIndexStore store(int index) {
        return backends.get(index).extension(HazelcastIndexStore.class)
                .map(HazelcastIndexStore.class::cast)
                .orElseThrow();
    }

    @Override
    public void close() {
        for (IndexBackend backend : backends) {
            try {
                backend.close();
            } catch (RuntimeException ignored) {
            }
        }
        for (HazelcastInstance hz : instances) {
            try {
                if (hz.getLifecycleService().isRunning()) {
                    hz.getLifecycleService().terminate();
                }
            } catch (RuntimeException ignored) {
            }
        }
    }
}
