package com.fourbytees.common.spi;

import java.util.List;

public record ClusterInfo(String localMemberId, String clusterName, int size, List<Member> members) {

    public record Member(String memberId, String address, String nodeId, boolean local) {}
}
