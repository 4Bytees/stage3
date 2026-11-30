package com.fourbytees.common.model;

import java.io.Serializable;

public record CrawlTask(String taskId, int bookId, Status status, String claimedBy, long claimedAtMs,
                        int attempts, String error, long createdAtMs) implements Serializable {

    public enum Status { PENDING, CLAIMED, DONE, FAILED }

    public static CrawlTask pending(String taskId, int bookId, long nowMs) {
        return new CrawlTask(taskId, bookId, Status.PENDING, null, 0L, 0, null, nowMs);
    }

    public CrawlTask claimed(String nodeId, long nowMs) {
        return new CrawlTask(taskId, bookId, Status.CLAIMED, nodeId, nowMs, attempts + 1, error, createdAtMs);
    }

    public CrawlTask done() {
        return new CrawlTask(taskId, bookId, Status.DONE, claimedBy, claimedAtMs, attempts, null, createdAtMs);
    }

    public CrawlTask failed(String message) {
        return new CrawlTask(taskId, bookId, Status.FAILED, claimedBy, claimedAtMs, attempts, message, createdAtMs);
    }

    public CrawlTask backToPending(String message) {
        return new CrawlTask(taskId, bookId, Status.PENDING, null, 0L, attempts, message, createdAtMs);
    }

    public boolean leaseExpired(long nowMs, long leaseMs) {
        return status == Status.CLAIMED && nowMs - claimedAtMs >= leaseMs;
    }
}
