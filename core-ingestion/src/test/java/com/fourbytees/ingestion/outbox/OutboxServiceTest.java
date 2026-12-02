package com.fourbytees.ingestion.outbox;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.store.KvDocumentStore;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

public class OutboxServiceTest {
    private final InMemoryCoordination coord = new InMemoryCoordination();
    private final DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "t");
    private final List<String> sent = Collections.synchronizedList(new ArrayList<>());
    private final AtomicBoolean brokerUp = new AtomicBoolean(true);

    private OutboxService outbox() {
        JmsSupplier.Sender sender = (queue, payload, persistent) -> {
            if (!brokerUp.get()) throw new IllegalStateException("broker down");
            assertEquals(SystemConstants.QUEUE_BOOKS_DOWNLOADED, queue);
            sent.add(payload);
        };
        return new OutboxService(documents, coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), sender);
    }

    @Test
    void publishesOnceAndMarksPublished() throws Exception {
        OutboxService outbox = outbox();
        documents.saveIfAbsent(1, "h", "b", "n");
        assertTrue(outbox.publish(1));
        assertTrue(outbox.publish(1));
        assertEquals(1, sent.size(), "second publish must not resend");
        assertTrue(documents.isPublished(1));
        assertTrue(sent.get(0).contains("\"book_id\":1"));
        assertEquals(SystemConstants.STATE_DOWNLOADED,
                coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE).get(1));
    }

    @Test
    void brokerOutageKeepsDocumentUnpublishedUntilRetry() throws Exception {
        OutboxService outbox = outbox();
        documents.saveIfAbsent(2, "h", "b", "n");
        brokerUp.set(false);
        assertFalse(outbox.publish(2));
        assertEquals(List.of(2), documents.listUnpublishedIds());
        assertFalse(documents.isPublished(2), "failed broker send must not confirm publication");
        assertEquals(0, sent.size());

        brokerUp.set(true);
        assertEquals(1, outbox.publishPending());
        assertEquals(1, sent.size());
        assertTrue(documents.listUnpublishedIds().isEmpty());
    }

    @Test
    void unreachableBrokerDoesNotMarkDocumentPublished() throws Exception {
        JmsSupplier unavailable = new JmsSupplier("tcp://127.0.0.1:1", 50, 2.0, 500, -1);
        try {
            OutboxService outbox = new OutboxService(documents,
                    coord.<Integer, String>map(SystemConstants.MAP_BOOK_STATE),
                    coord.keyedLock(SystemConstants.LOCKS_PUBLISH), unavailable.sender());
            documents.saveIfAbsent(4, "h", "b", "n");

            assertFalse(outbox.publish(4));
            assertFalse(documents.isPublished(4));
        } finally {
            unavailable.close();
        }
    }

    @Test
    void nothingIsPublishedForAMissingDocument() {
        assertFalse(outbox().publish(404));
        assertEquals(0, sent.size());
    }

    @Test
    void concurrentPublishersSendOneEvent() throws Exception {
        OutboxService outbox = outbox();
        documents.saveIfAbsent(3, "h", "b", "n");
        Thread[] pool = new Thread[10];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new Thread(() -> outbox.publish(3));
            pool[i].start();
        }
        for (Thread t : pool) t.join();
        assertEquals(1, sent.size());
    }
}
