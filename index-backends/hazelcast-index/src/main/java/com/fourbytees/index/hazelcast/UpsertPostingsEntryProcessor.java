package com.fourbytees.index.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Partition-local {@link EntryProcessor} that idempotently sets (overwrites) the term frequency of
 * {@code bookId} on the primary partition owner and its synchronous backups without global locks or CP.
 *
 * <p>Supports both single-key execution ({@code executeOnKey}) and partition-grouped batch execution
 * ({@code executeOnKeys} / {@code submitToKeys}).</p>
 */
public final class UpsertPostingsEntryProcessor
        implements EntryProcessor<String, TermPostings, MutationReceipt>, HazelcastInstanceAware, DataSerializable {

    private static final long serialVersionUID = 1L;

    private int bookId;
    private int singleFrequency;
    private Map<String, Integer> frequenciesByTerm;
    private transient HazelcastInstance hazelcastInstance;

    public UpsertPostingsEntryProcessor() {
    }

    public UpsertPostingsEntryProcessor(int bookId, int frequency) {
        if (frequency <= 0) {
            throw new IllegalArgumentException("Frequency must be > 0, got: " + frequency);
        }
        this.bookId = bookId;
        this.singleFrequency = frequency;
        this.frequenciesByTerm = null;
    }

    public UpsertPostingsEntryProcessor(int bookId, Map<String, Integer> frequenciesByTerm) {
        this.bookId = bookId;
        this.singleFrequency = 0;
        this.frequenciesByTerm = new HashMap<>(frequenciesByTerm);
    }

    @Override
    public void setHazelcastInstance(HazelcastInstance hazelcastInstance) {
        this.hazelcastInstance = hazelcastInstance;
    }

    @Override
    public MutationReceipt process(Map.Entry<String, TermPostings> entry) {
        String term = entry.getKey();
        int targetFreq = frequenciesByTerm != null
                ? frequenciesByTerm.getOrDefault(term, 0)
                : singleFrequency;

        TermPostings current = entry.getValue();
        int prevFreq = 0;
        if (targetFreq <= 0) {
            if (current != null) {
                Integer removed = current.remove(bookId);
                if (removed != null) {
                    prevFreq = removed;
                    entry.setValue(current.isEmpty() ? null : current);
                }
            }
            return buildReceipt(term, prevFreq, 0);
        }

        if (current == null) {
            current = new TermPostings(4);
        }
        Integer prev = current.put(bookId, targetFreq);
        if (prev != null) {
            prevFreq = prev;
        }
        entry.setValue(current);
        return buildReceipt(term, prevFreq, targetFreq);
    }

    private MutationReceipt buildReceipt(String term, int prevFreq, int newFreq) {
        if (hazelcastInstance == null) {
            return new MutationReceipt("unknown", "unknown", -1, prevFreq, newFreq);
        }
        Member local = hazelcastInstance.getCluster().getLocalMember();
        String memberUuid = local.getUuid().toString();
        String attr = local.getAttribute("nodeId");
        String nodeId = (attr != null && !attr.isBlank()) ? attr : hazelcastInstance.getName();
        int partitionId = hazelcastInstance.getPartitionService().getPartition(term).getPartitionId();
        return new MutationReceipt(memberUuid, nodeId, partitionId, prevFreq, newFreq);
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(bookId);
        out.writeInt(singleFrequency);
        if (frequenciesByTerm == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(frequenciesByTerm.size());
            for (Map.Entry<String, Integer> e : frequenciesByTerm.entrySet()) {
                out.writeString(e.getKey());
                out.writeInt(e.getValue());
            }
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.bookId = in.readInt();
        this.singleFrequency = in.readInt();
        int mapSize = in.readInt();
        if (mapSize < 0) {
            this.frequenciesByTerm = null;
        } else {
            Map<String, Integer> map = new HashMap<>(Math.max(4, (int) (mapSize / 0.75f) + 1));
            for (int i = 0; i < mapSize; i++) {
                String term = in.readString();
                int freq = in.readInt();
                map.put(term, freq);
            }
            this.frequenciesByTerm = map;
        }
    }
}
