package com.fourbytees.common.node;

import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.spi.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class TaskLedger {
    private static final Logger log = LoggerFactory.getLogger(TaskLedger.class);
    public static final String MDC_TASK_ID = "taskId";

    private final NodeIdentity identity;
    private final KeyValueStore<String, LedgerEntry> store;
    private final Map<String, AtomicLong> executed = new ConcurrentHashMap<>();

    public TaskLedger(NodeIdentity identity, KeyValueStore<String, LedgerEntry> store) {
        this.identity = identity;
        this.store = store;
    }

    public Scope begin(String type, int bookId) {
        return begin(type, bookId, TaskIds.newTaskId(type, bookId));
    }

    public Scope begin(String type, int bookId, String taskId) {
        return new Scope(type, bookId, taskId);
    }

    public long executedHere(String type) {
        AtomicLong counter = executed.get(type);
        return counter == null ? 0L : counter.get();
    }

    public Map<String, Long> executedHereByType() {
        Map<String, Long> out = new java.util.TreeMap<>();
        executed.forEach((type, counter) -> out.put(type, counter.get()));
        return out;
    }

    public List<LedgerEntry> entries(String type, String nodeId, int limit) {
        List<LedgerEntry> out = new ArrayList<>();
        for (LedgerEntry entry : store.values()) {
            if (type != null && !type.equals(entry.type())) continue;
            if (nodeId != null && !nodeId.equals(entry.nodeId())) continue;
            out.add(entry);
        }
        out.sort(Comparator.comparingLong(LedgerEntry::endedAtMs).reversed());
        return limit > 0 && out.size() > limit ? new ArrayList<>(out.subList(0, limit)) : out;
    }

    public final class Scope implements AutoCloseable {
        private final String type;
        private final int bookId;
        private final String taskId;
        private final long startedAtMs = System.currentTimeMillis();
        private final String previousTaskId;
        private String status = "ok";
        private String detail = "";
        private boolean discarded;
        private boolean closed;

        private Scope(String type, int bookId, String taskId) {
            this.type = type;
            this.bookId = bookId;
            this.taskId = taskId;
            this.previousTaskId = MDC.get(MDC_TASK_ID);
            MDC.put(MDC_TASK_ID, taskId);
        }

        public String taskId() { return taskId; }

        public void detail(String text) { this.detail = text == null ? "" : text; }

        public void fail(String message) {
            this.status = "error";
            this.detail = message == null ? "" : message;
        }

        public void discard() { this.discarded = true; }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            try {
                if (!discarded) {
                    LedgerEntry entry = new LedgerEntry(taskId, type, bookId, identity.nodeId(),
                            startedAtMs, System.currentTimeMillis(), status, detail);
                    try {
                        store.put(taskId, entry);
                    } catch (RuntimeException e) {
                        log.warn("Could not record task {} in the ledger: {}", taskId, e.toString());
                    }
                    executed.computeIfAbsent(type, k -> new AtomicLong()).incrementAndGet();
                    log.info("TASK {} type={} book={} node={} status={} {}ms",
                            taskId, type, bookId, identity.nodeId(), status,
                            System.currentTimeMillis() - startedAtMs);
                }
            } finally {
                if (previousTaskId == null) {
                    MDC.remove(MDC_TASK_ID);
                } else {
                    MDC.put(MDC_TASK_ID, previousTaskId);
                }
            }
        }
    }
}
