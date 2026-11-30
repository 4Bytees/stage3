package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.events.BookIndexed;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.KeyedLock;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class BookIndexedPublisher {
    private static final Logger log = LoggerFactory.getLogger(BookIndexedPublisher.class);

    private final KeyValueStore<String, String> outbox;
    private final KeyedLock outboxLock;
    private final JmsSupplier.Sender sender;
    private final int maxAttempts;
    private final long retryDelayMs;
    private final Gson gson = new Gson();

    public BookIndexedPublisher(KeyValueStore<String, String> outbox, KeyedLock outboxLock,
                                JmsSupplier.Sender sender, int maxAttempts, long retryDelayMs) {
        this.outbox = outbox;
        this.outboxLock = outboxLock;
        this.sender = sender;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.retryDelayMs = Math.max(0L, retryDelayMs);
    }

    public void record(BookIndexed event) {
        outbox.put(event.getEvent_id(), gson.toJson(event));
    }

    public boolean publish(BookIndexed event) {
        String payload = gson.toJson(event);
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                sender.send(SystemConstants.QUEUE_BOOKS_INDEXED, payload, true);
                outbox.remove(event.getEvent_id());
                return true;
            } catch (Exception e) {
                log.warn("Attempt {}/{} to publish BookIndexed {} (book {}) failed: {}", attempt, maxAttempts,
                        event.getEvent_id(), event.getBook_id(), e.toString());
                if (attempt < maxAttempts && !pause(retryDelayMs * attempt)) break;
            }
        }
        log.error("BookIndexed {} for book {} could not be published; it stays in the outbox.",
                event.getEvent_id(), event.getBook_id());
        return false;
    }

    public int flushPending(long minAgeMs) {
        int delivered = 0;
        long now = System.currentTimeMillis();
        for (Map.Entry<String, String> entry : new ArrayList<>(outbox.entries().entrySet())) {
            String eventId = entry.getKey();
            if (ageMs(entry.getValue(), now) < minAgeMs) continue;
            if (!outboxLock.tryLock(eventId)) continue;
            try {
                String payload = outbox.get(eventId);
                if (payload == null) continue;
                sender.send(SystemConstants.QUEUE_BOOKS_INDEXED, payload, true);
                outbox.remove(eventId);
                delivered++;
                log.info("Delivered pending BookIndexed {} from the outbox.", eventId);
            } catch (Exception e) {
                log.warn("Pending BookIndexed {} is still undeliverable: {}", eventId, e.toString());
            } finally {
                outboxLock.unlock(eventId);
            }
        }
        return delivered;
    }

    public List<String> pendingEventIds() {
        return new ArrayList<>(outbox.keys());
    }

    private long ageMs(String payload, long now) {
        try {
            BookIndexed event = gson.fromJson(payload, BookIndexed.class);
            return Math.max(0L, now - Instant.parse(event.getIndexed_at()).toEpochMilli());
        } catch (RuntimeException e) {
            return Long.MAX_VALUE;
        }
    }

    private boolean pause(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
