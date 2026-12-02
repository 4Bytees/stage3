package com.fourbytees.indexing.messaging;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.events.BookDownloaded;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.indexing.config.IndexingConfig;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.fourbytees.indexing.service.IndexingResult;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BookDownloadedHandler {
    private static final Logger log = LoggerFactory.getLogger(BookDownloadedHandler.class);

    public enum Action {
        ACK,
        RECOVER,
        DEAD_LETTER
    }

    public record Decision(Action action, int bookId, String dlqPayload) {}

    private final IndexingOrchestrator orchestrator;
    private final KeyValueStore<Integer, Integer> retries;
    private final KeyValueStore<Integer, String> bookState;
    private final IndexingConfig config;
    private final String workerId;
    private final String nodeHost;
    private final Gson gson = new Gson();

    public BookDownloadedHandler(IndexingOrchestrator orchestrator, KeyValueStore<Integer, Integer> retries,
                                 KeyValueStore<Integer, String> bookState, IndexingConfig config) {
        this(orchestrator, retries, bookState, config, "unknown", "unknown");
    }

    public BookDownloadedHandler(IndexingOrchestrator orchestrator, KeyValueStore<Integer, Integer> retries,
                                 KeyValueStore<Integer, String> bookState, IndexingConfig config,
                                 String workerId, String nodeHost) {
        this.orchestrator = orchestrator;
        this.retries = retries;
        this.bookState = bookState;
        this.config = config;
        this.workerId = workerId;
        this.nodeHost = nodeHost;
    }

    public Decision handle(String payload) {
        int bookId = -1;
        String eventId = "unknown";
        try {
            BookDownloaded event = gson.fromJson(payload, BookDownloaded.class);
            if (event == null) {
                return poison(bookId, "empty payload");
            }
            bookId = event.getBook_id();
            eventId = event.getEvent_id();
            log.info("JMS index task started worker_id={} node_host={} book_id={} event_id={}",
                    workerId, nodeHost, bookId, eventId);
            IndexingResult result = orchestrator.indexDownloadedBook(bookId);
            switch (result) {
                case INDEXED, ALREADY_INDEXED -> {
                    retries.remove(bookId);
                    log.info("JMS index task completed worker_id={} node_host={} book_id={} event_id={} result={}",
                            workerId, nodeHost, bookId, eventId, result);
                    return new Decision(Action.ACK, bookId, null);
                }
                default -> {
                    log.info("JMS index task deferred worker_id={} node_host={} book_id={} event_id={} result={}",
                            workerId, nodeHost, bookId, eventId, result);
                    return new Decision(Action.RECOVER, bookId, null);
                }
            }
        } catch (com.google.gson.JsonParseException e) {
            return poison(bookId, "malformed JSON: " + e.getMessage());
        } catch (Exception e) {
            log.error("JMS index task failed worker_id={} node_host={} book_id={} event_id={}",
                    workerId, nodeHost, bookId, eventId, e);
            return failure(bookId, e);
        }
    }

    private Decision failure(int bookId, Exception e) {
        Integer previous = retries.get(bookId);
        int attempts = (previous == null ? 0 : previous) + 1;
        retries.put(bookId, attempts);
        if (attempts >= config.maxRetries) {
            log.warn("Book {} exceeded max retries ({}). Routing to DLQ.", bookId, attempts);
            bookState.put(bookId, SystemConstants.STATE_FAILED);
            return new Decision(Action.DEAD_LETTER, bookId, dlq(bookId, String.valueOf(e.getMessage()), attempts));
        }
        bookState.put(bookId, SystemConstants.STATE_DOWNLOADED);
        return new Decision(Action.RECOVER, bookId, null);
    }

    private Decision poison(int bookId, String reason) {
        log.error("Unprocessable BookDownloaded message: {}", reason);
        return new Decision(Action.DEAD_LETTER, bookId, dlq(bookId, reason, 0));
    }

    private String dlq(int bookId, String error, int attempts) {
        java.util.Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("error", error);
        body.put("attempts", attempts);
        return gson.toJson(body);
    }
}
