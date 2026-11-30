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
    private final Gson gson = new Gson();

    public BookDownloadedHandler(IndexingOrchestrator orchestrator, KeyValueStore<Integer, Integer> retries,
                                 KeyValueStore<Integer, String> bookState, IndexingConfig config) {
        this.orchestrator = orchestrator;
        this.retries = retries;
        this.bookState = bookState;
        this.config = config;
    }

    public Decision handle(String payload) {
        int bookId = -1;
        try {
            BookDownloaded event = gson.fromJson(payload, BookDownloaded.class);
            if (event == null) {
                return poison(bookId, "empty payload");
            }
            bookId = event.getBook_id();
            IndexingResult result = orchestrator.indexDownloadedBook(bookId);
            switch (result) {
                case INDEXED, ALREADY_INDEXED -> {
                    retries.remove(bookId);
                    return new Decision(Action.ACK, bookId, null);
                }
                default -> {
                    return new Decision(Action.RECOVER, bookId, null);
                }
            }
        } catch (com.google.gson.JsonParseException e) {
            return poison(bookId, "malformed JSON: " + e.getMessage());
        } catch (Exception e) {
            log.error("Failed to index book {}", bookId, e);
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
