package com.fourbytees.ingestion.http;

import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.google.gson.Gson;
import io.javalin.http.Context;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;

public class IngestionHandlers {
    private static final long DEFAULT_WAIT_MS = 30_000L;

    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final OutboxService outbox;
    private final BooleanSupplier roleEnabled;
    private final Gson gson = new Gson();

    public IngestionHandlers(CrawlTaskQueue queue, DocumentStore documents, OutboxService outbox,
                             BooleanSupplier roleEnabled) {
        this.queue = queue;
        this.documents = documents;
        this.outbox = outbox;
        this.roleEnabled = roleEnabled;
    }

    private void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    private boolean roleOff(Context ctx) {
        if (roleEnabled.getAsBoolean()) return false;
        json(ctx, 503, Map.of("error", "Service Unavailable", "message", "Role 'crawl' is not enabled on this node."));
        return true;
    }

    private static Integer parseId(String raw) {
        try {
            int id = Integer.parseInt(raw);
            return id > 0 ? id : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public void ingest(Context ctx) {
        if (roleOff(ctx)) return;
        Integer bookId = parseId(ctx.pathParam("id"));
        if (bookId == null) {
            json(ctx, 400, Map.of("error", "Bad Request", "message", "Invalid book ID format."));
            return;
        }
        if (documents.exists(bookId)) {
            outbox.publish(bookId);   // no-op when already published; repairs a missed publication
            json(ctx, 200, Map.of("book_id", bookId, "status", "already_downloaded"));
            return;
        }
        CrawlTaskQueue.EnqueueResult enqueued = queue.enqueue(bookId);
        long waitMs = waitMillis(ctx.queryParam("wait"));
        if (waitMs <= 0) {
            json(ctx, 202, queuedBody(bookId, enqueued));
            return;
        }
        long deadline = System.currentTimeMillis() + waitMs;
        while (System.currentTimeMillis() < deadline) {
            Optional<CrawlTask> task = queue.get(bookId);
            if (documents.exists(bookId)) {
                json(ctx, 200, Map.of("book_id", bookId, "status", "downloaded", "path", "document:" + bookId));
                return;
            }
            if (task.isPresent() && task.get().status() == CrawlTask.Status.FAILED) {
                String error = String.valueOf(task.get().error());
                if (error.contains("HTTP 404")) {
                    json(ctx, 404, Map.of("book_id", bookId, "status", "FAILED_404"));
                } else {
                    json(ctx, 500, Map.of("error", error));
                }
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        json(ctx, 202, queuedBody(bookId, enqueued));
    }

    private static long waitMillis(String raw) {
        if (raw == null || raw.isBlank() || "false".equalsIgnoreCase(raw)) return 0L;
        if ("true".equalsIgnoreCase(raw)) return DEFAULT_WAIT_MS;
        try {
            return Math.max(0L, Math.min(Long.parseLong(raw.trim()), 300_000L));
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static Map<String, Object> queuedBody(int bookId, CrawlTaskQueue.EnqueueResult result) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        body.put("status", result.outcome() == CrawlTaskQueue.EnqueueOutcome.ALREADY_QUEUED ? "already_queued" : "queued");
        body.put("task_id", result.task().taskId());
        return body;
    }

    public void status(Context ctx) {
        if (roleOff(ctx)) return;
        Integer bookId = parseId(ctx.pathParam("id"));
        if (bookId == null) {
            json(ctx, 400, Map.of("error", "Bad Request", "message", "Invalid book ID format."));
            return;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", bookId);
        if (documents.exists(bookId)) {
            body.put("status", "available");
        } else {
            Optional<CrawlTask> task = queue.get(bookId);
            if (task.isEmpty()) {
                body.put("status", "not_found");
            } else {
                body.put("status", task.get().status() == CrawlTask.Status.FAILED ? "failed" : "queued");
                body.put("task_id", task.get().taskId());
                body.put("claimed_by", task.get().claimedBy());
                body.put("attempts", task.get().attempts());
                if (task.get().error() != null) body.put("error", task.get().error());
            }
        }
        json(ctx, 200, body);
    }

    public void list(Context ctx) {
        if (roleOff(ctx)) return;
        var ids = documents.listIds();
        json(ctx, 200, Map.of("count", ids.size(), "books", ids));
    }

    public void tasks(Context ctx) {
        if (roleOff(ctx)) return;
        CrawlTask.Status filter = null;
        String status = ctx.queryParam("status");
        if (status != null && !status.isBlank()) {
            try {
                filter = CrawlTask.Status.valueOf(status.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                json(ctx, 400, Map.of("error", "Bad Request", "message", "Unknown status '" + status + "'."));
                return;
            }
        }
        int limit = 100;
        String limitRaw = ctx.queryParam("limit");
        if (limitRaw != null && !limitRaw.isBlank()) {
            try {
                limit = Math.max(1, Math.min(1000, Integer.parseInt(limitRaw.trim())));
            } catch (NumberFormatException e) {
                json(ctx, 400, Map.of("error", "Bad Request", "message", "Parameter 'limit' must be an integer."));
                return;
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("stats", queue.stats());
        body.put("tasks", queue.list(filter, limit));
        json(ctx, 200, body);
    }
}
