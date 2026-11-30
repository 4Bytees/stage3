package com.fourbytees.indexing.config;

import com.fourbytees.common.config.Env;

public class IndexingConfig {
    public final int workerThreads;
    public final int jmsConsumers;
    public final int maxRetries;
    public final long indexingTimeoutMs;
    public final int bookIndexedPublishAttempts;
    public final long bookIndexedRetryDelayMs;
    public final long outboxFlushIntervalMs;
    public final long outboxMinAgeMs;
    public final long retryLaterDelayMs;
    public final long writerLockLeaseMs;
    public final long rebuildLockLeaseMs;
    public final long receiveTimeoutMs;

    public IndexingConfig() {
        this(Env.getInt("INDEX_WORKER_THREADS", 4), Env.getInt("JMS_CONSUMERS", 2), Env.getInt("MAX_RETRIES", 3),
                Env.getLong("INDEXING_TIMEOUT_MS", 300_000), Env.getInt("BOOK_INDEXED_PUBLISH_ATTEMPTS", 3),
                Env.getLong("BOOK_INDEXED_RETRY_DELAY_MS", 200), Env.getLong("OUTBOX_FLUSH_INTERVAL_MS", 10_000),
                Env.getLong("OUTBOX_MIN_AGE_MS", 5_000), Env.getLong("RETRY_LATER_DELAY_MS", 500),
                Env.getLong("INDEX_WRITER_LEASE_MS", 60_000), Env.getLong("INDEX_REBUILD_LEASE_MS", 600_000),
                Env.getLong("JMS_RECEIVE_TIMEOUT_MS", 1_000));
    }

    public IndexingConfig(int workerThreads, int jmsConsumers, int maxRetries, long indexingTimeoutMs,
                          int bookIndexedPublishAttempts, long bookIndexedRetryDelayMs, long outboxFlushIntervalMs,
                          long outboxMinAgeMs, long retryLaterDelayMs, long writerLockLeaseMs,
                          long rebuildLockLeaseMs, long receiveTimeoutMs) {
        this.workerThreads = workerThreads;
        this.jmsConsumers = jmsConsumers;
        this.maxRetries = maxRetries;
        this.indexingTimeoutMs = indexingTimeoutMs;
        this.bookIndexedPublishAttempts = bookIndexedPublishAttempts;
        this.bookIndexedRetryDelayMs = bookIndexedRetryDelayMs;
        this.outboxFlushIntervalMs = outboxFlushIntervalMs;
        this.outboxMinAgeMs = outboxMinAgeMs;
        this.retryLaterDelayMs = retryLaterDelayMs;
        this.writerLockLeaseMs = writerLockLeaseMs;
        this.rebuildLockLeaseMs = rebuildLockLeaseMs;
        this.receiveTimeoutMs = receiveTimeoutMs;
    }

    public static IndexingConfig forTests() {
        return new IndexingConfig(2, 1, 3, 300_000, 2, 1, 50, 0, 0, 5_000, 30_000, 50);
    }
}
