package com.fourbytees.search.role;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.role.Role;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class SearchRole implements Role {
    private static final Logger log = LoggerFactory.getLogger(SearchRole.class);

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong served = new AtomicLong();
    private final Runnable syncTask;
    private final long syncIntervalMs;
    private volatile Thread syncThread;

    public SearchRole() {
        this(null, 1000L);
    }

    public SearchRole(Runnable syncTask, long syncIntervalMs) {
        this.syncTask = syncTask;
        this.syncIntervalMs = Math.max(100L, syncIntervalMs);
    }

    @Override public String name() { return SystemConstants.ROLE_SEARCH; }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        if (syncTask != null) {
            Thread t = new Thread(this::syncLoop, "search-snapshot-sync");
            t.setDaemon(true);
            this.syncThread = t;
            t.start();
        }
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) return;
        Thread t = this.syncThread;
        this.syncThread = null;
        if (t != null) {
            t.interrupt();
            try {
                t.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override public boolean isRunning() { return running.get(); }

    public void countRequest() { served.incrementAndGet(); }

    private void syncLoop() {
        while (running.get()) {
            try {
                syncTask.run();
            } catch (RuntimeException e) {
                log.warn("Snapshot sync loop error: {}", e.toString());
            }
            if (!running.get()) {
                return;
            }
            try {
                Thread.sleep(syncIntervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("running", isRunning());
        out.put("requestsServed", served.get());
        return out;
    }
}
