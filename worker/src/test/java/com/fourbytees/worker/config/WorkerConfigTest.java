package com.fourbytees.worker.config;

import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

public class WorkerConfigTest {
    @Test
    void parsesRoleLists() {
        assertEquals(Set.of("crawl", "index", "search"), WorkerConfig.parseRoles("crawl,index,search"));
        assertEquals(Set.of("search"), WorkerConfig.parseRoles(" SEARCH "));
        assertTrue(WorkerConfig.parseRoles("").isEmpty());
        assertTrue(WorkerConfig.parseRoles(null).isEmpty());
    }

    @Test
    void aTypoInTheRolesFailsFast() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> WorkerConfig.parseRoles("crawl,serch"));
        assertTrue(e.getMessage().contains("serch"));
    }
}
