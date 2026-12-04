package com.fourbytees.common.coord.memory;

import com.fourbytees.common.spi.ClusterInfo;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DistributedLock;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.KeyedLock;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public class InMemoryCoordination implements Coordination {
    private final Map<String, InMemoryStore<?, ?>> stores = new ConcurrentHashMap<>();
    private final Map<String, Map<Object, ReentrantLock>> keyedLocks = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> exclusive = new ConcurrentHashMap<>();

    @Override
    @SuppressWarnings("unchecked")
    public <K, V> KeyValueStore<K, V> map(String name) {
        return (KeyValueStore<K, V>) stores.computeIfAbsent(name, n -> new InMemoryStore<K, V>());
    }

    @Override
    public KeyedLock keyedLock(String name) {
        Map<Object, ReentrantLock> locks = keyedLocks.computeIfAbsent(name, n -> new ConcurrentHashMap<>());
        return new KeyedLock() {
            private ReentrantLock lockFor(Object key) {
                return locks.computeIfAbsent(key, k -> new ReentrantLock());
            }

            @Override public void lock(Object key) { lockFor(key).lock(); }

            @Override public boolean tryLock(Object key) { return lockFor(key).tryLock(); }

            @Override public void unlock(Object key) { lockFor(key).unlock(); }
        };
    }

    @Override
    public DistributedLock exclusiveLock(String name, long leaseMs) {
        ReentrantLock lock = exclusive.computeIfAbsent(name, n -> new ReentrantLock());
        return new DistributedLock() {
            @Override public void lock() { lock.lock(); }

            @Override public boolean tryLock() { return lock.tryLock(); }

            @Override public boolean tryLock(long waitMs) throws InterruptedException {
                return lock.tryLock(waitMs, TimeUnit.MILLISECONDS);
            }

            @Override public void unlock() { lock.unlock(); }
        };
    }

    @Override
    public ClusterInfo clusterInfo() {
        return new ClusterInfo("in-memory", "in-memory", 1,
                List.of(new ClusterInfo.Member("in-memory", "local", "local", true)));
    }
}
