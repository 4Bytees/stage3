package com.fourbytees.indexing.http;

import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.google.gson.Gson;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

public class IndexHandlers {
    private static final Logger log = LoggerFactory.getLogger(IndexHandlers.class);

    private final IndexingOrchestrator orchestrator;
    private final Supplier<IndexWriter> writer;
    private final IndexRebuilder rebuilder;
    private final BooleanSupplier roleEnabled;
    private final Gson gson = new Gson();

    public IndexHandlers(IndexingOrchestrator orchestrator, Supplier<IndexWriter> writer, IndexRebuilder rebuilder,
                         BooleanSupplier roleEnabled) {
        this.orchestrator = orchestrator;
        this.writer = writer;
        this.rebuilder = rebuilder;
        this.roleEnabled = roleEnabled;
    }

    private void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    private boolean roleOff(Context ctx) {
        if (roleEnabled.getAsBoolean()) return false;
        json(ctx, 503, ApiErrors.serviceUnavailable("Role 'index' is not enabled on this node."));
        return true;
    }

    public void updateSingle(Context ctx) {
        if (roleOff(ctx)) return;
        int bookId;
        try {
            bookId = Integer.parseInt(ctx.pathParam("id"));
        } catch (NumberFormatException e) {
            json(ctx, 400, ApiErrors.badRequest("Invalid book ID"));
            return;
        }
        if (bookId <= 0) {
            json(ctx, 400, ApiErrors.badRequest("Invalid book ID"));
            return;
        }
        try {
            boolean updated = orchestrator.indexBook(bookId, true);
            if (updated) {
                json(ctx, 200, Map.of("book_id", bookId, "index", "updated"));
            } else {
                log.error("Index update returned false for book {}", bookId);
                json(ctx, 500, ApiErrors.internalServerError());
            }
        } catch (java.nio.file.NoSuchFileException e) {
            json(ctx, 404, ApiErrors.notFound("Book document not found"));
        } catch (Exception e) {
            log.error("Storage or indexing failure while updating book {}", bookId, e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        }
    }

    public void rebuildAll(Context ctx) {
        if (roleOff(ctx)) return;
        try {
            IndexRebuilder.RebuildResult result = rebuilder.rebuild();
            json(ctx, 200, Map.of("books_processed", result.booksProcessed(),
                    "elapsed_time", String.format(Locale.ROOT, "%.2fs", result.elapsedSeconds())));
        } catch (IndexRebuilder.RebuildInProgressException e) {
            json(ctx, 409, ApiErrors.conflict("An index rebuild is already in progress"));
        } catch (IndexRebuilder.RebuildFailedException e) {
            log.error("Index rebuild failed", e);
            int status = ApiErrors.statusForFailure(e);
            if (status == 503) {
                json(ctx, 503, ApiErrors.storageUnavailable());
            } else {
                json(ctx, 500, Map.of("error", "Index rebuild failed. The previous index remains active."));
            }
        } catch (RuntimeException e) {
            log.error("Unexpected failure while rebuilding index", e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        }
    }

    public void status(Context ctx) {
        if (roleOff(ctx)) return;
        try {
            IndexWriter w = writer.get();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("books_indexed", w.indexedBooksCount());
            body.put("index_size_MB", Math.round(w.sizeMb() * 100.0) / 100.0);
            body.put("checked_at", Instant.now().toString());
            json(ctx, 200, body);
        } catch (RuntimeException e) {
            log.error("Storage or backend failure while reading /internal/index/status", e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        }
    }
}
