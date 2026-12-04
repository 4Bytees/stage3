package com.fourbytees.common.coord.hz;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.spi.KeyValueStore;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

public class HazelcastKv<K, V> implements KeyValueStore<K, V> {
    private final IMap<K, V> map;

    public HazelcastKv(IMap<K, V> map) {
        this.map = map;
    }

    private <T> T call(String op, Supplier<T> action) {
        try {
            return action.get();
        } catch (HazelcastException | HazelcastInstanceNotActiveException e) {
            throw new StorageException("Hazelcast coordination map '" + map.getName() + "' failed during " + op, e);
        }
    }

    @Override public V get(K key) { return call("get", () -> map.get(key)); }

    @Override public V put(K key, V value) { return call("put", () -> map.put(key, value)); }

    @Override public V putIfAbsent(K key, V value) { return call("putIfAbsent", () -> map.putIfAbsent(key, value)); }

    @Override public boolean replace(K key, V expected, V update) { return call("replace", () -> map.replace(key, expected, update)); }

    @Override public V remove(K key) { return call("remove", () -> map.remove(key)); }

    @Override public boolean remove(K key, V expected) { return call("remove", () -> map.remove(key, expected)); }

    @Override public boolean containsKey(K key) { return call("containsKey", () -> map.containsKey(key)); }

    @Override public Collection<V> values() { return call("values", () -> new ArrayList<>(map.values())); }

    @Override public Set<K> keys() { return call("keys", () -> new HashSet<>(map.keySet())); }

    @Override public Map<K, V> entries() { return call("entries", () -> new HashMap<>(map)); }

    @Override public int size() { return call("size", map::size); }

    @Override public void clear() {
        try {
            map.clear();
        } catch (HazelcastException | HazelcastInstanceNotActiveException e) {
            throw new StorageException("Hazelcast coordination map '" + map.getName() + "' failed during clear", e);
        }
    }

    @Override
    public void addChangeListener(BiConsumer<K, V> listener) {
        try {
            map.addEntryListener(new Listener<>(listener), true);
        } catch (HazelcastException | HazelcastInstanceNotActiveException e) {
            throw new StorageException("Hazelcast coordination map '" + map.getName() + "' failed during addChangeListener", e);
        }
    }

    private static final class Listener<K, V> implements EntryAddedListener<K, V>, EntryUpdatedListener<K, V> {
        private final BiConsumer<K, V> delegate;

        private Listener(BiConsumer<K, V> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void entryAdded(EntryEvent<K, V> event) {
            delegate.accept(event.getKey(), event.getValue());
        }

        @Override
        public void entryUpdated(EntryEvent<K, V> event) {
            delegate.accept(event.getKey(), event.getValue());
        }
    }
}
