package com.fourbytees.indexing.service;

import com.fourbytees.common.events.BookIndexed;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class BookIndexedPublisherTest {
    private final IndexingFixture f = new IndexingFixture();

    @Test
    void successfulPublishRemovesTheOutboxEntry() {
        BookIndexed event = new BookIndexed("e1", 1, 1);
        f.publisher.record(event);
        assertEquals(1, f.publisher.pendingEventIds().size());
        assertTrue(f.publisher.publish(event));
        assertTrue(f.publisher.pendingEventIds().isEmpty());
        assertEquals(1, f.published.size());
    }

    @Test
    void failedPublishKeepsTheEventAndKeepsItsId() {
        BookIndexed event = new BookIndexed("e2", 2, 2);
        f.publisher.record(event);
        f.brokerUp.set(false);
        assertFalse(f.publisher.publish(event));
        assertEquals(java.util.List.of("e2"), f.publisher.pendingEventIds());

        f.brokerUp.set(true);
        assertEquals(1, f.publisher.flushPending(0));
        assertTrue(f.published.get(0).contains("\"event_id\":\"e2\""), "same event id on redelivery");
    }

    @Test
    void youngEntriesAreNotFlushedYet() {
        BookIndexed event = new BookIndexed("e3", 3, 3);
        f.publisher.record(event);
        assertEquals(0, f.publisher.flushPending(60_000));
        assertEquals(1, f.publisher.flushPending(0));
    }

    @Test
    void corruptOutboxEntryDoesNotBlockOthers() {
        f.outbox.put("bad", "{not json");
        BookIndexed good = new BookIndexed("good", 4, 4);
        f.publisher.record(good);
        int delivered = f.publisher.flushPending(0);
        assertTrue(delivered >= 1);
        assertTrue(f.published.stream().anyMatch(p -> p.contains("\"event_id\":\"good\"")));
    }
}
