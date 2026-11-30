package com.fourbytees.common.spi;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

public interface KeyValueStore<K, V> {

    V get(K key);

    V put(K key, V value);

    V putIfAbsent(K key, V value);

    boolean replace(K key, V expected, V update);

    V remove(K key);

    boolean remove(K key, V expected);

    boolean containsKey(K key);

    Collection<V> values();

    Set<K> keys();

    Map<K, V> entries();

    int size();

    void clear();

    void addChangeListener(BiConsumer<K, V> listener);
}
