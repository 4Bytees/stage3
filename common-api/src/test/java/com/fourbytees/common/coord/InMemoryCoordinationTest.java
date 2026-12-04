package com.fourbytees.common.coord;

import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.spi.IndexVersion;
import com.fourbytees.common.spi.KeyValueStore;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

public class InMemoryCoordinationTest {

    @Test
    void compareAndSetSemantics() {
        KeyValueStore<String, String> map = new InMemoryCoordination().map("m");
        assertNull(map.putIfAbsent("k", "v1"));
        assertEquals("v1", map.putIfAbsent("k", "v2"));
        assertFalse(map.replace("k", "wrong", "v3"));
        assertTrue(map.replace("k", "v1", "v3"));
        assertEquals("v3", map.get("k"));
        assertFalse(map.remove("k", "v1"));
        assertTrue(map.remove("k", "v3"));
        assertFalse(map.containsKey("k"));
    }

    @Test
    void indexVersionIsMonotonicUnderConcurrency() throws Exception {
        IndexVersion version = new InMemoryCoordination().indexVersion();
        assertEquals(0, version.current());
        Set<Long> seen = ConcurrentHashMap.newKeySet();
        Thread[] pool = new Thread[8];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new Thread(() -> { for (int j = 0; j < 50; j++) seen.add(version.increment()); });
            pool[i].start();
        }
        for (Thread t : pool) t.join();
        assertEquals(400, seen.size(), "every increment must return a distinct value");
        assertEquals(400, version.current());
    }

    @Test
    void changeListenerSeesAddsAndUpdates() {
        KeyValueStore<String, String> map = new InMemoryCoordination().map("m");
        java.util.List<String> events = new java.util.ArrayList<>();
        map.addChangeListener((k, v) -> events.add(k + "=" + v));
        map.put("a", "1");
        map.put("a", "2");
        assertEquals(java.util.List.of("a=1", "a=2"), events);
    }
}
