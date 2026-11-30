package com.fourbytees.common.model;

import java.io.Serializable;

public record DocumentRecord(int bookId, String header, String body, long storedAtMs,
                             String storedBy, boolean published) implements Serializable {

    public DocumentRecord asPublished() {
        return new DocumentRecord(bookId, header, body, storedAtMs, storedBy, true);
    }
}
