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

    @Test
    void snapshotAdvertisementUsesPhysicalHostAndPort() {
        WorkerConfig config = new WorkerConfig(7000, Set.of("index"), "local-sqlite", "hazelcast",
                "./data/datalake", "tcp://localhost:61616", 120_000, 3, false, true, 0,
                "worker-index", "node-2", false, "node-1", 8500, "node-2", 7000,
                "192.168.1.102", 7081);

        assertEquals("192.168.1.102", config.snapshotAdvertiseHost);
        assertEquals(7081, config.snapshotAdvertisePort);
        assertEquals("http://192.168.1.102:7081", config.snapshotBaseUrl());
    }

    @Test
    void snapshotAdvertisementFallsBackToWorkerAdvertisement() {
        WorkerConfig config = new WorkerConfig(7000, Set.of("index"), "local-sqlite", "hazelcast",
                "./data/datalake", "tcp://localhost:61616", 120_000, 3, false, true, 0,
                "worker-index", "node-2", false, "node-1", 8500, "192.168.1.102", 7081,
                "", 7081);

        assertEquals("192.168.1.102", config.snapshotAdvertiseHost);
        assertEquals("http://192.168.1.102:7081", config.snapshotBaseUrl());
    }
}
