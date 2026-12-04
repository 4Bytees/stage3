package com.fourbytees.common.coord.hz;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.spi.ClusterInfo;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DistributedLock;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.KeyedLock;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class HazelcastCoordination implements Coordination {
    private final HazelcastInstance hazelcast;

    public HazelcastCoordination(HazelcastInstance hazelcast) {
        this.hazelcast = hazelcast;
    }

    public HazelcastInstance hazelcast() {
        return hazelcast;
    }

    @Override
    public <K, V> KeyValueStore<K, V> map(String name) {
        IMap<K, V> map = hazelcast.getMap(name);
        return new HazelcastKv<>(map);
    }

    @Override
    public KeyedLock keyedLock(String name) {
        IMap<Object, Object> map = hazelcast.getMap(name);
        return new KeyedLock() {
            @Override public void lock(Object key) { map.lock(key); }

            @Override public boolean tryLock(Object key) { return map.tryLock(key); }

            @Override public void unlock(Object key) { map.unlock(key); }
        };
    }

    @Override
    public DistributedLock exclusiveLock(String name, long leaseMs) {
        IMap<String, Object> map = hazelcast.getMap(SystemConstants.LOCKS_CLUSTER);
        return new DistributedLock() {
            @Override public void lock() { map.lock(name, leaseMs, TimeUnit.MILLISECONDS); }

            @Override public boolean tryLock() {
                try {
                    return map.tryLock(name, 0, TimeUnit.MILLISECONDS, leaseMs, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }

            @Override public boolean tryLock(long waitMs) throws InterruptedException {
                return map.tryLock(name, waitMs, TimeUnit.MILLISECONDS, leaseMs, TimeUnit.MILLISECONDS);
            }

            @Override public void unlock() { map.unlock(name); }
        };
    }

    @Override
    public ClusterInfo clusterInfo() {
        try {
            Member local = hazelcast.getCluster().getLocalMember();
            List<ClusterInfo.Member> members = new ArrayList<>();
            for (Member member : hazelcast.getCluster().getMembers()) {
                members.add(new ClusterInfo.Member(
                        member.getUuid().toString(),
                        String.valueOf(member.getAddress()),
                        member.getAttribute("nodeId"),
                        member.getUuid().equals(local.getUuid())));
            }
            return new ClusterInfo(local.getUuid().toString(), hazelcast.getConfig().getClusterName(),
                    members.size(), members);
        } catch (HazelcastException | HazelcastInstanceNotActiveException e) {
            throw new StorageException("Hazelcast cluster info is unavailable", e);
        }
    }
}
