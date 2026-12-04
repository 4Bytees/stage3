package com.fourbytees.common.spi;

public record BackendContext(String nodeId, Coordination coordination, Object clusterHandle) {

    public BackendContext {
    }
}
