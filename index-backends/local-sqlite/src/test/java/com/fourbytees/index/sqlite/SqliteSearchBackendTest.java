package com.fourbytees.index.sqlite;

import com.fourbytees.common.model.BookMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqliteSearchBackendTest {
    @TempDir
    Path tempDir;

    @Test
    void emptyPageStillReportsGlobalMatchCount() throws Exception {
        String databasePath = tempDir.resolve("empty-page.db").toString();
        SqliteStore store = new SqliteStore(databasePath);
        store.saveBookIndex(new BookMetadata(1, "First", "Jane Austen", "en", 1813),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(2, "Second", "Jane Austen", "en", 1814),
                Map.of("novel", List.of(1)));
        SqliteSearchBackend backend = new SqliteSearchBackend(databasePath, 1);
        try {
            var result = backend.search("novel", null, null, null, 10, 5);
            assertEquals(0, result.books().size());
            assertEquals(2, result.total());
        } finally {
            backend.close();
        }
    }

    @Test
    void authorFilterTreatsLikeWildcardsAndApostrophesAsLiteralCharacters() throws Exception {
        String databasePath = tempDir.resolve("literal-author.db").toString();
        SqliteStore store = new SqliteStore(databasePath);
        store.saveBookIndex(new BookMetadata(1, "Literal", "Jane O'Brien 100%_\\ Doe", "en", 1813),
                Map.of("novel", List.of(1)));
        store.saveBookIndex(new BookMetadata(2, "Wildcard", "Jane O'Brien 100XX\\Y Doe", "en", 1814),
                Map.of("novel", List.of(1)));
        SqliteSearchBackend backend = new SqliteSearchBackend(databasePath, 1);
        try {
            var result = backend.search("novel", "O'Brien 100%_\\", null, null, 0, 10);
            assertEquals(1, result.total());
            assertEquals(1, result.books().size());
            assertEquals(1, result.books().get(0).getBook_id());
        } finally {
            backend.close();
        }
    }
}
