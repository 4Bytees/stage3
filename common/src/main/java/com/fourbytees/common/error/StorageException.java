package com.fourbytees.common.error;

/**
 * Runtime exception indicating that an underlying storage or distributed state backend failed
 * (I/O error, SQLite failure, or unavailable Hazelcast member), distinct from an empty result.
 */
public class StorageException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public StorageException(String message) {
        super(message);
    }

    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
