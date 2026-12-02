package com.fourbytees.index.hazelcast;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.Map;

/**
 * Partition-local {@link EntryProcessor} that removes {@code bookId} from a term's posting list,
 * deleting the map entry altogether when no books remain for that term (preventing orphan terms).
 */
public final class RemoveBookPostingsEntryProcessor
        implements EntryProcessor<String, TermPostings, MutationReceipt>, HazelcastInstanceAware, DataSerializable {

    private static final long serialVersionUID = 1L;

    private int bookId;
    private transient HazelcastInstance hazelcastInstance;

    public RemoveBookPostingsEntryProcessor() {
    }

    public RemoveBookPostingsEntryProcessor(int bookId) {
        this.bookId = bookId;
    }

    @Override
    public void setHazelcastInstance(HazelcastInstance hazelcastInstance) {
        this.hazelcastInstance = hazelcastInstance;
    }

    @Override
    public MutationReceipt process(Map.Entry<String, TermPostings> entry) {
        TermPostings current = entry.getValue();
        int prevFreq = 0;
        if (current != null) {
            Integer removed = current.remove(bookId);
            if (removed != null) {
                prevFreq = removed;
                entry.setValue(current.isEmpty() ? null : current);
            }
        }
        return buildReceipt(entry.getKey(), prevFreq);
    }

    private MutationReceipt buildReceipt(String term, int prevFreq) {
        if (hazelcastInstance == null) {
            return new MutationReceipt("unknown", "unknown", -1, prevFreq, 0);
        }
        Member local = hazelcastInstance.getCluster().getLocalMember();
        String memberUuid = local.getUuid().toString();
        String attr = local.getAttribute("nodeId");
        String nodeId = (attr != null && !attr.isBlank()) ? attr : hazelcastInstance.getName();
        int partitionId = hazelcastInstance.getPartitionService().getPartition(term).getPartitionId();
        return new MutationReceipt(memberUuid, nodeId, partitionId, prevFreq, 0);
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeInt(bookId);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.bookId = in.readInt();
    }
}
