package com.fourbytees.common.store;

import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.DocumentStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class DocumentStoreTest {

    private DocumentStore kv() {
        return new KvDocumentStore(new InMemoryCoordination().<Integer, DocumentRecord>map("documents"), "test");
    }

    private void contract(DocumentStore store) throws Exception {
        assertFalse(store.exists(7));
        assertTrue(store.get(7).isEmpty());

        assertTrue(store.saveIfAbsent(7, "header 7", "body 7", "node-a"));
        assertFalse(store.saveIfAbsent(7, "OTHER", "OTHER", "node-b"), "second save must not overwrite");
        assertTrue(store.saveIfAbsent(3, "header 3", "body 3", "node-a"));

        assertTrue(store.exists(7));
        DocumentRecord record = store.get(7).orElseThrow();
        assertEquals("header 7", record.header());
        assertEquals("body 7", record.body());
        assertEquals(List.of(3, 7), store.listIds());

        assertFalse(store.isPublished(7));
        assertEquals(List.of(3, 7), store.listUnpublishedIds());
        store.markPublished(7);
        assertTrue(store.isPublished(7));
        assertEquals(List.of(3), store.listUnpublishedIds());
        assertEquals("body 7", store.get(7).orElseThrow().body());
        assertFalse(store.describe().isBlank());
    }

    @Test
    void kvStoreHonoursContract() throws Exception {
        contract(kv());
    }

    @Test
    void fileStoreHonoursContract(@TempDir Path dir) throws Exception {
        contract(new FileDocumentStore(dir));
    }

    @Test
    void concurrentSavesStoreExactlyOnce() throws Exception {
        DocumentStore store = kv();
        int threads = 12;
        java.util.concurrent.atomic.AtomicInteger winners = new java.util.concurrent.atomic.AtomicInteger();
        Thread[] pool = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            final int n = i;
            pool[i] = new Thread(() -> {
                try {
                    if (store.saveIfAbsent(1, "h" + n, "b" + n, "node" + n)) winners.incrementAndGet();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }
        for (Thread t : pool) t.start();
        for (Thread t : pool) t.join();
        assertEquals(1, winners.get());
    }
}
