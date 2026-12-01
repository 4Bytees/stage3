package com.fourbytees.index.hazelcast;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;

/**
 * Execution receipt returned by partition-local {@code EntryProcessor} mutations so callers and
 * audit logs can verify which cluster member and partition executed each term mutation.
 */
public final class MutationReceipt implements DataSerializable {
    private String ownerMemberUuid;
    private String ownerNodeId;
    private int partitionId;
    private int previousFrequency;
    private int newFrequency;

    public MutationReceipt() {
    }

    public MutationReceipt(String ownerMemberUuid, String ownerNodeId, int partitionId,
                           int previousFrequency, int newFrequency) {
        this.ownerMemberUuid = ownerMemberUuid == null ? "unknown" : ownerMemberUuid;
        this.ownerNodeId = ownerNodeId == null ? "unknown" : ownerNodeId;
        this.partitionId = partitionId;
        this.previousFrequency = previousFrequency;
        this.newFrequency = newFrequency;
    }

    public String ownerMemberUuid() {
        return ownerMemberUuid;
    }

    public String ownerNodeId() {
        return ownerNodeId;
    }

    public int partitionId() {
        return partitionId;
    }

    public int previousFrequency() {
        return previousFrequency;
    }

    public int newFrequency() {
        return newFrequency;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(ownerMemberUuid == null ? "unknown" : ownerMemberUuid);
        out.writeString(ownerNodeId == null ? "unknown" : ownerNodeId);
        out.writeInt(partitionId);
        out.writeInt(previousFrequency);
        out.writeInt(newFrequency);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.ownerMemberUuid = in.readString();
        this.ownerNodeId = in.readString();
        this.partitionId = in.readInt();
        this.previousFrequency = in.readInt();
        this.newFrequency = in.readInt();
    }
}
