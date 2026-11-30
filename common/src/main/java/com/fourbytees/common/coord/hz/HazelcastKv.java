package com.fourbytees.common.coord.hz;

import com.fourbytees.common.spi.KeyValueStore;
import com.hazelcast.core.EntryEvent;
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

public class HazelcastKv<K, V> implements KeyValueStore<K, V> {
    private final IMap<K, V> map;

    public HazelcastKv(IMap<K, V> map) {
        this.map = map;
    }

    @Override public V get(K key) { return map.get(key); }

    @Override public V put(K key, V value) { return map.put(key, value); }

    @Override public V putIfAbsent(K key, V value) { return map.putIfAbsent(key, value); }

    @Override public boolean replace(K key, V expected, V update) { return map.replace(key, expected, update); }

    @Override public V remove(K key) { return map.remove(key); }

    @Override public boolean remove(K key, V expected) { return map.remove(key, expected); }

    @Override public boolean containsKey(K key) { return map.containsKey(key); }

    @Override public Collection<V> values() { return new ArrayList<>(map.values()); }

    @Override public Set<K> keys() { return new HashSet<>(map.keySet()); }

    @Override public Map<K, V> entries() { return new HashMap<>(map); }

    @Override public int size() { return map.size(); }

    @Override public void clear() { map.clear(); }

    @Override
    public void addChangeListener(BiConsumer<K, V> listener) {
        map.addEntryListener(new Listener<>(listener), true);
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
