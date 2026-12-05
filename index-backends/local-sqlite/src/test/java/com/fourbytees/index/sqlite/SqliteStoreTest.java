package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqliteStoreTest {
    @TempDir
    Path tempDir;

    @Test
    void savesReplacesAtomicallyAndCountsBooks() throws Exception {
        Path primaryPath = tempDir.resolve("primary.db");
        Path replacementPath = tempDir.resolve("replacement.db");

        SqliteStore primary = new SqliteStore(primaryPath.toString());
        primary.saveBookIndex(new BookMetadata(1, "Old Book", "Author A", "en", 1900),
                Map.of("alpha", List.of(1, 2)));
        // Idempotent overwrite of same book
        primary.saveBookIndex(new BookMetadata(1, "Updated Book", "Author A", "en", 1901),
                Map.of("beta", List.of(3)));
        assertEquals(1, primary.booksCount());
        assertTrue(primary.sizeMb() > 0.0);

        SqliteStore replacement = new SqliteStore(replacementPath.toString());
        replacement.saveBookIndex(new BookMetadata(10, "Book Ten", "Author B", "es", 2000),
                Map.of("gamma", List.of(1)));
        replacement.saveBookIndex(new BookMetadata(11, "Book Eleven", "Author C", "fr", 2001),
                Map.of("gamma", List.of(1, 2)));

        primary.replaceContentsFrom(replacementPath.toAbsolutePath().toString());
        assertEquals(2, primary.booksCount());

        SqliteSearchBackend reader = new SqliteSearchBackend(primaryPath.toString(), 1);
        try {
            assertTrue(reader.getBookById(1).isEmpty(), "old books must be cleared on atomic swap");
            assertEquals("Book Ten", reader.getBookById(10).orElseThrow().getTitle());
            assertEquals(2, reader.search("gamma", null, null, null, 0, 10).total());
        } finally {
            reader.close();
        }
    }

    @Test
    void booksCountThrowsStorageExceptionWhenDatabaseSchemaIsBroken() throws Exception {
        Path dbPath = tempDir.resolve("broken.db");
        SqliteStore store = new SqliteStore(dbPath.toString());

        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
             Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE books;");
        }

        assertThrows(StorageException.class, store::booksCount);
    }

    @Test
    void schemaCreatesPostingsBookIdIndexAndConnectionsApplyBusyTimeout() throws Exception {
        Path dbPath = tempDir.resolve("schema-check.db");
        SqliteStore store = new SqliteStore(dbPath.toString());

        boolean hasBookIdIndex = false;
        int busyTimeoutMs = 0;
        try (Connection conn = store.openConnection(); Statement stmt = conn.createStatement()) {
            try (var rs = stmt.executeQuery("PRAGMA index_list('postings');")) {
                while (rs.next()) {
                    if ("idx_postings_book_id".equals(rs.getString("name"))) {
                        hasBookIdIndex = true;
                    }
                }
            }
            try (var rs = stmt.executeQuery("PRAGMA busy_timeout;")) {
                if (rs.next()) {
                    busyTimeoutMs = rs.getInt(1);
                }
            }
        }
        assertTrue(hasBookIdIndex, "postings table must have idx_postings_book_id index to avoid full table scans on delete");
        assertEquals(SqliteStore.BUSY_TIMEOUT_MS, busyTimeoutMs, "SQLite store connections must apply busy_timeout");
    }
}
