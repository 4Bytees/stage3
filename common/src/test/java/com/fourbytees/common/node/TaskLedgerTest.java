package com.fourbytees.common.node;

import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.model.LedgerEntry;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class TaskLedgerTest {

    private TaskLedger ledger(String nodeId, InMemoryCoordination coord) {
        return new TaskLedger(new NodeIdentity(nodeId, "host", "127.0.0.1", 1L, Instant.now()),
                coord.<String, LedgerEntry>map("task-ledger"));
    }

    @Test
    void recordsWhichNodeRanWhichTask() {
        InMemoryCoordination coord = new InMemoryCoordination();
        TaskLedger a = ledger("node-a", coord);
        TaskLedger b = ledger("node-b", coord);

        try (TaskLedger.Scope s = a.begin("crawl", 11)) { s.detail("ok"); }
        try (TaskLedger.Scope s = a.begin("index", 11)) { s.fail("boom"); }
        try (TaskLedger.Scope s = b.begin("crawl", 12)) { }

        assertEquals(1, a.executedHere("index"));
        assertEquals(1, b.executedHere("crawl"));
        assertEquals(0, b.executedHere("index"));

        List<LedgerEntry> all = a.entries(null, null, 0);
        assertEquals(3, all.size());
        assertEquals(2, a.entries("crawl", null, 0).size());
        assertEquals(1, a.entries(null, "node-b", 0).size());
        LedgerEntry failed = a.entries("index", null, 0).get(0);
        assertEquals("error", failed.status());
        assertEquals("boom", failed.detail());
        assertEquals("node-a", failed.nodeId());
    }

    @Test
    void discardedScopeLeavesNoTrace() {
        InMemoryCoordination coord = new InMemoryCoordination();
        TaskLedger a = ledger("node-a", coord);
        try (TaskLedger.Scope s = a.begin("index", 5)) { s.discard(); }
        assertEquals(0, a.entries(null, null, 0).size());
        assertEquals(0, a.executedHere("index"));
    }

    @Test
    void limitReturnsNewestFirst() throws Exception {
        InMemoryCoordination coord = new InMemoryCoordination();
        TaskLedger a = ledger("node-a", coord);
        for (int i = 1; i <= 5; i++) {
            try (TaskLedger.Scope s = a.begin("crawl", i)) { Thread.sleep(3); }
        }
        List<LedgerEntry> two = a.entries(null, null, 2);
        assertEquals(2, two.size());
        assertEquals(5, two.get(0).bookId());
    }

    @Test
    void taskIdsAreUniqueAndReadable() {
        String one = TaskIds.newTaskId("crawl", 42);
        String two = TaskIds.newTaskId("crawl", 42);
        assertTrue(one.startsWith("crawl-42-"));
        assertFalse(one.equals(two));
    }
}
