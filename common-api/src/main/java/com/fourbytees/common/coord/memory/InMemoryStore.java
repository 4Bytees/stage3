package com.fourbytees.common.coord.memory;

import com.fourbytees.common.spi.KeyValueStore;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;

public class InMemoryStore<K, V> implements KeyValueStore<K, V> {
    private final ConcurrentHashMap<K, V> map = new ConcurrentHashMap<>();
    private final List<BiConsumer<K, V>> listeners = new CopyOnWriteArrayList<>();

    @Override public V get(K key) { return map.get(key); }

    @Override public V put(K key, V value) {
        V previous = map.put(key, value);
        notifyListeners(key, value);
        return previous;
    }

    @Override public V putIfAbsent(K key, V value) {
        V previous = map.putIfAbsent(key, value);
        if (previous == null) notifyListeners(key, value);
        return previous;
    }

    @Override public boolean replace(K key, V expected, V update) {
        boolean replaced = map.replace(key, expected, update);
        if (replaced) notifyListeners(key, update);
        return replaced;
    }

    @Override public V remove(K key) { return map.remove(key); }

    @Override public boolean remove(K key, V expected) { return map.remove(key, expected); }

    @Override public boolean containsKey(K key) { return map.containsKey(key); }

    @Override public Collection<V> values() { return new ArrayList<>(map.values()); }

    @Override public Set<K> keys() { return new java.util.HashSet<>(map.keySet()); }

    @Override public Map<K, V> entries() { return new HashMap<>(map); }

    @Override public int size() { return map.size(); }

    @Override public void clear() { map.clear(); }

    @Override public void addChangeListener(BiConsumer<K, V> listener) { listeners.add(listener); }

    private void notifyListeners(K key, V value) {
        for (BiConsumer<K, V> listener : listeners) {
            listener.accept(key, value);
        }
    }
}
