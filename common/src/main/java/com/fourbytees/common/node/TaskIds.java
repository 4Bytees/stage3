package com.fourbytees.common.node;

import java.util.UUID;

public final class TaskIds {
    private TaskIds() {}

    public static String newTaskId(String type, int bookId) {
        return type + "-" + (bookId > 0 ? bookId : "x") + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public static String newRequestId() {
        return "req-" + UUID.randomUUID().toString().substring(0, 12);
    }
}
