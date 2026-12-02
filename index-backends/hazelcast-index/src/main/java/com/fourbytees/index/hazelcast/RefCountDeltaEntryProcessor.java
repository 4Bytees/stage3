package com.fourbytees.index.hazelcast;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.Map;

/**
 * Atomic reference-counter {@link EntryProcessor} for auxiliary facet maps ({@code languages}, {@code years}).
 * Removes the key when the reference count drops to {@code <= 0}.
 */
public final class RefCountDeltaEntryProcessor<K>
        implements EntryProcessor<K, Integer, Integer>, DataSerializable {

    private static final long serialVersionUID = 1L;

    private int delta;

    public RefCountDeltaEntryProcessor() {
    }

    public RefCountDeltaEntryProcessor(int delta) {
        this.delta = delta;
    }

    @Override
    public Integer process(Map.Entry<K, Integer> entry) {
        int current = entry.getValue() == null ? 0 : entry.getValue();
        int next = current + delta;
        if (next <= 0) {
            entry.setValue(null);
            return 0;
        }
        entry.setValue(next);
        return next;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(delta);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.delta = in.readInt();
    }
}
