package com.fourbytees.indexing.role;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.role.Role;
import com.fourbytees.indexing.config.IndexingConfig;
import com.fourbytees.indexing.messaging.BookDownloadedConsumer;
import com.fourbytees.indexing.messaging.BookDownloadedHandler;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class IndexRole implements Role {
    private static final Logger log = LoggerFactory.getLogger(IndexRole.class);

    private final IndexingConfig config;
    private final JmsSupplier jms;
    private final BookDownloadedHandler handler;
    private final IndexingOrchestrator orchestrator;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<Thread> threads = new ArrayList<>();

    public IndexRole(IndexingConfig config, JmsSupplier jms, BookDownloadedHandler handler,
                     IndexingOrchestrator orchestrator) {
        this.config = config;
        this.jms = jms;
        this.handler = handler;
        this.orchestrator = orchestrator;
    }

    @Override public String name() { return SystemConstants.ROLE_INDEX; }

    @Override public boolean isRunning() { return running.get(); }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        for (int i = 0; i < Math.max(1, config.jmsConsumers); i++) {
            Thread t = new Thread(new BookDownloadedConsumer(jms, config, handler, running), "index-jms-" + i);
            t.setDaemon(true);
            threads.add(t);
            t.start();
        }
        Thread flusher = new Thread(this::flushLoop, "index-outbox-flusher");
        flusher.setDaemon(true);
        threads.add(flusher);
        flusher.start();
        log.info("Role index started with {} JMS consumers", config.jmsConsumers);
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) return;
        for (Thread t : threads) t.interrupt();
        for (Thread t : threads) {
            try {
                t.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        threads.clear();
        log.info("Role index stopped");
    }

    @Override
    public Map<String, Object> status() {
        return Map.of("running", isRunning(), "jmsConsumers", config.jmsConsumers, "brokerReachable", jms.isAvailable());
    }

    private void flushLoop() {
        while (running.get()) {
            try {
                Thread.sleep(config.outboxFlushIntervalMs);
                orchestrator.flushPendingEvents();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.warn("Outbox flush error: {}", e.toString());
            }
        }
    }
}
