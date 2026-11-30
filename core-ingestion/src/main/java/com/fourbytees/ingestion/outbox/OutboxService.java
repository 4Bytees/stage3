package com.fourbytees.ingestion.outbox;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.events.BookDownloaded;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.KeyedLock;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;

public class OutboxService {
    private static final Logger log = LoggerFactory.getLogger(OutboxService.class);

    private final DocumentStore documents;
    private final KeyValueStore<Integer, String> bookState;
    private final KeyedLock publishLock;
    private final JmsSupplier.Sender sender;
    private final Gson gson = new Gson();

    public OutboxService(DocumentStore documents, KeyValueStore<Integer, String> bookState,
                         KeyedLock publishLock, JmsSupplier.Sender sender) {
        this.documents = documents;
        this.bookState = bookState;
        this.publishLock = publishLock;
        this.sender = sender;
    }

    public boolean publish(int bookId) {
        if (!documents.exists(bookId)) {
            return false;
        }
        publishLock.lock(bookId);
        try {
            if (documents.isPublished(bookId)) {
                return true;
            }
            bookState.putIfAbsent(bookId, SystemConstants.STATE_DOWNLOADED);
            BookDownloaded event = new BookDownloaded(UUID.randomUUID().toString(), bookId, "document:" + bookId);
            sender.send(SystemConstants.QUEUE_BOOKS_DOWNLOADED, gson.toJson(event), true);
            documents.markPublished(bookId);
            log.info("Published BookDownloaded for book {} (event {})", bookId, event.getEvent_id());
            return true;
        } catch (Exception e) {
            log.warn("Could not publish BookDownloaded for book {}: {} (will retry)", bookId, e.toString());
            return false;
        } finally {
            publishLock.unlock(bookId);
        }
    }

    public int publishPending() {
        int published = 0;
        for (int bookId : documents.listUnpublishedIds()) {
            if (publish(bookId)) published++;
        }
        return published;
    }
}
