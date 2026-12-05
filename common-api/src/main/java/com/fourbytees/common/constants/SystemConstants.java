package com.fourbytees.common.constants;

public final class SystemConstants {
    private SystemConstants() {}

    public static final String STATE_DOWNLOADED = "DOWNLOADED";
    public static final String STATE_INDEXING = "INDEXING";
    public static final String STATE_INDEXED = "INDEXED";
    public static final String STATE_FAILED = "FAILED";

    public static final String MAP_BOOK_STATE = "book-state";
    public static final String MAP_BOOK_CLAIMS = "book-claims";
    public static final String MAP_BOOK_RETRIES = "book-retries";
    public static final String MAP_BOOK_INDEXED_OUTBOX = "book-indexed-outbox";

    public static final String QUEUE_BOOKS_DOWNLOADED = "books.downloaded";
    public static final String QUEUE_BOOKS_INDEXED = "books.indexed";
    public static final String QUEUE_BOOKS_DLQ = "books.dlq";

    public static final String ROLE_CRAWL = "crawl";
    public static final String ROLE_INDEX = "index";
    public static final String ROLE_SEARCH = "search";

    public static final String MAP_CRAWL_TASKS = "crawl-tasks";
    public static final String MAP_DOCUMENTS = "documents";
    public static final String MAP_UNPUBLISHED_DOCS = "unpublished-docs";
    public static final String MAP_TASK_LEDGER = "task-ledger";
    public static final String MAP_ROLE_ASSIGNMENTS = "role-assignments";
    public static final String MAP_INDEX_META = "index-meta";
    public static final String LOCKS_PUBLISH = "lock-book-publish";
    public static final String LOCKS_CLUSTER = "lock-cluster";

    public static final String LOCK_INDEX_WRITER = "index-writer";
    public static final String LOCK_INDEX_REBUILD = "index-rebuild";
    public static final String INDEX_VERSION_KEY = "index-published-version";
    /** Design A: highest snapshot version whose file is already available to download. */
    public static final String INDEX_SNAPSHOT_VERSION_KEY = "index-snapshot-version";
    /** Design A: per-version announcements "url|sha256|size" and publish timestamps in map index-meta. */
    public static final String SNAPSHOT_ANNOUNCE_PREFIX = "snapshot:";
    public static final String SNAPSHOT_PUBLISHED_AT_PREFIX = "publishedAt:";

    public static final String TASK_CRAWL = "crawl";
    public static final String TASK_INDEX = "index";
    public static final String TASK_SEARCH = "search";
}
