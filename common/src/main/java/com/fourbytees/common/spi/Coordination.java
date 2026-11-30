package com.fourbytees.common.spi;

import com.fourbytees.common.constants.SystemConstants;

public interface Coordination {

    <K, V> KeyValueStore<K, V> map(String name);

    KeyedLock keyedLock(String name);

    DistributedLock exclusiveLock(String name, long leaseMs);

    ClusterInfo clusterInfo();

    default IndexVersion indexVersion() {
        return new KvIndexVersion(this.<String, Long>map(SystemConstants.MAP_INDEX_META));
    }

    final class KvIndexVersion implements IndexVersion {
        private final KeyValueStore<String, Long> store;

        public KvIndexVersion(KeyValueStore<String, Long> store) {
            this.store = store;
        }

        @Override
        public long current() {
            Long value = store.get(SystemConstants.INDEX_VERSION_KEY);
            return value == null ? 0L : value;
        }

        @Override
        public long increment() {
            while (true) {
                Long current = store.get(SystemConstants.INDEX_VERSION_KEY);
                if (current == null) {
                    if (store.putIfAbsent(SystemConstants.INDEX_VERSION_KEY, 1L) == null) {
                        return 1L;
                    }
                } else if (store.replace(SystemConstants.INDEX_VERSION_KEY, current, current + 1)) {
                    return current + 1;
                }
            }
        }
    }
}
