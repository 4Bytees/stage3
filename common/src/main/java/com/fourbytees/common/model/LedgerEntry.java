package com.fourbytees.common.model;

import java.io.Serializable;

public record LedgerEntry(String taskId, String type, int bookId, String nodeId,
                          long startedAtMs, long endedAtMs, String status, String detail) implements Serializable {
}
