package com.fourbytees.common.coord.hz;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HazelcastSettingsTest {
    private static HazelcastSettings settings(int cpMemberCount) {
        return new HazelcastSettings("test", "node-1", 5701, true, List.of(), "tcp", "", "",
                1, 2, 15, cpMemberCount, 100);
    }

    @Test
    void cpSubsystemCanBeDisabledForLocalProfiles() {
        var config = HazelcastNode.buildConfig(settings(0));
        assertEquals(0, config.getCPSubsystemConfig().getCPMemberCount());
    }

    @Test
    void cpSubsystemUsesAtLeastThreeMembersAndMatchingGroupSize() {
        var config = HazelcastNode.buildConfig(settings(3));
        assertEquals(3, config.getCPSubsystemConfig().getCPMemberCount());
        assertEquals(3, config.getCPSubsystemConfig().getGroupSize());
    }

    @Test
    void rejectsInvalidCpClusterSizes() {
        assertThrows(IllegalArgumentException.class, () -> settings(-1));
        assertThrows(IllegalArgumentException.class, () -> settings(1));
        assertThrows(IllegalArgumentException.class, () -> settings(2));
        assertThrows(IllegalArgumentException.class, () -> settings(4));
        assertThrows(IllegalArgumentException.class, () -> settings(6));
    }

    @Test
    void acceptsHigherOddCpClusterSizes() {
        var config = HazelcastNode.buildConfig(settings(5));
        assertEquals(5, config.getCPSubsystemConfig().getCPMemberCount());
        assertEquals(5, config.getCPSubsystemConfig().getGroupSize());
    }
}
