package com.fourbytees.index.hazelcast;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Compact distributed posting list for a single normalized term ({@code bookId -> termFrequency}).
 */
public final class TermPostings implements DataSerializable {
    private Map<Integer, Integer> frequencies;

    public TermPostings() {
        this.frequencies = new HashMap<>();
    }

    public TermPostings(int initialCapacity) {
        this.frequencies = new HashMap<>(Math.max(4, (int) (initialCapacity / 0.75f) + 1));
    }

    /**
     * Overwrites the frequency for {@code bookId} (idempotent on re-indexing).
     *
     * @return previous frequency, or {@code null} if {@code bookId} was not present.
     */
    public Integer put(int bookId, int frequency) {
        if (frequency <= 0) {
            return frequencies.remove(bookId);
        }
        return frequencies.put(bookId, frequency);
    }

    public Integer remove(int bookId) {
        return frequencies.remove(bookId);
    }

    public int frequencyOf(int bookId) {
        Integer f = frequencies.get(bookId);
        return f == null ? 0 : f;
    }

    public boolean isEmpty() {
        return frequencies.isEmpty();
    }

    public int size() {
        return frequencies.size();
    }

    public Set<Integer> bookIds() {
        return Collections.unmodifiableSet(frequencies.keySet());
    }

    public Map<Integer, Integer> entries() {
        return Collections.unmodifiableMap(frequencies);
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(frequencies.size());
        for (Map.Entry<Integer, Integer> entry : frequencies.entrySet()) {
            out.writeInt(entry.getKey());
            out.writeInt(entry.getValue());
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        int size = in.readInt();
        Map<Integer, Integer> map = new HashMap<>(Math.max(4, (int) (size / 0.75f) + 1));
        for (int i = 0; i < size; i++) {
            int bookId = in.readInt();
            int freq = in.readInt();
            map.put(bookId, freq);
        }
        this.frequencies = map;
    }
}
