package com.fourbytees.index.hazelcast;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks atomic read/write telemetry for Design B: local vs. remote partition lookups,
 * lookup latency statistics, and per-owner mutation counts.
 */
final class HazelcastMetricsRegistry {
    private final AtomicLong localReads = new AtomicLong();
    private final AtomicLong remoteReads = new AtomicLong();
    private final AtomicLong totalLookupLatencyNs = new AtomicLong();
    private final AtomicLong lastLookupLatencyNs = new AtomicLong();
    private final AtomicLong maxLookupLatencyNs = new AtomicLong();

    private final AtomicLong booksIndexedFromThisNode = new AtomicLong();
    private final ConcurrentHashMap<String, AtomicLong> mutationsByOwnerNode = new ConcurrentHashMap<>();

    void recordTermLookup(boolean localPartition, long latencyNs) {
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

    void recordBookMutations(Collection<MutationReceipt> receipts) {
        booksIndexedFromThisNode.incrementAndGet();
        for (MutationReceipt r : receipts) {
            if (r != null && r.ownerNodeId() != null) {
                mutationsByOwnerNode.computeIfAbsent(r.ownerNodeId(), k -> new AtomicLong()).incrementAndGet();
            }
        }
    }

    long localReads() {
        return localReads.get();
    }

    long remoteReads() {
        return remoteReads.get();
    }

    double remoteReadRatio() {
        long local = localReads.get();
        long remote = remoteReads.get();
        long total = local + remote;
        return total == 0L ? 0.0 : round4((double) remote / total);
    }

    double avgLookupLatencyMs() {
        long total = localReads.get() + remoteReads.get();
        return total == 0L ? 0.0 : round4((totalLookupLatencyNs.get() / 1_000_000.0) / total);
    }

    Map<String, Long> mutationsByOwnerNodeSnapshot() {
        Map<String, Long> ownerMutations = new TreeMap<>();
        mutationsByOwnerNode.forEach((k, v) -> ownerMutations.put(k, v.get()));
        return ownerMutations;
    }

    Map<String, Object> readsSnapshot() {
        long local = localReads.get();
        long remote = remoteReads.get();
        long totalReads = local + remote;
        double ratio = totalReads == 0L ? 0.0 : round4((double) remote / totalReads);

        Map<String, Object> reads = new LinkedHashMap<>();
        reads.put("localReads", local);
        reads.put("remoteReads", remote);
        reads.put("totalReads", totalReads);
        reads.put("remoteReadRatio", ratio);
        reads.put("remoteReadPercent", round2(ratio * 100.0));
        reads.put("avgLookupLatencyMs", avgLookupLatencyMs());
        reads.put("lastLookupLatencyMs", round4(lastLookupLatencyNs.get() / 1_000_000.0));
        reads.put("maxLookupLatencyMs", round4(maxLookupLatencyNs.get() / 1_000_000.0));
        return reads;
    }

    Map<String, Object> writesSnapshot(Map<String, Long> ownerMutations) {
        Map<String, Object> writes = new LinkedHashMap<>();
        writes.put("booksIndexedFromThisNode", booksIndexedFromThisNode.get());
        writes.put("mutationsByOwnerNode", ownerMutations);
        return writes;
    }

    static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    static double round4(double value) {
        return Math.round(value * 10_000.0) / 10_000.0;
    }
}
