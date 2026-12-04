package com.fourbytees.index.sqlite;

import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.RebuildSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqliteIndexWriterAndRebuildTest {
    @TempDir
    Path tempDir;

    @Test
    void rebuildCommitAtomicallyReplacesExistingIndex() throws Exception {
        Path dbPath = tempDir.resolve("writer-commit.db");
        SqliteStore store = new SqliteStore(dbPath.toString());
        SqliteIndexWriter writer = new SqliteIndexWriter(store);

        writer.saveBookIndex(new BookMetadata(1, "Stale Book", "Old Author", "en", 1800),
                Map.of("stale", List.of(1)));
        assertEquals(1, writer.indexedBooksCount());

        RebuildSession session = writer.beginRebuild();
        session.saveBookIndex(new BookMetadata(2, "Fresh One", "New Author", "en", 1950),
                Map.of("fresh", List.of(1, 2)));
        session.saveBookIndex(new BookMetadata(3, "Fresh Two", "New Author", "es", 1960),
                Map.of("fresh", List.of(1)));
        session.commit();

        assertEquals(2, writer.indexedBooksCount());
        SqliteSearchBackend reader = new SqliteSearchBackend(dbPath.toString(), 1);
        try {
            assertEquals(0, reader.search("stale", null, null, null, 0, 10).total());
            var result = reader.search("fresh", null, null, null, 0, 10);
            assertEquals(2, result.total());
            assertEquals(2, result.books().get(0).getBook_id());
        } finally {
            reader.close();
        }
    }

    @Test
    void rebuildAbortPreservesPreviousIndex() throws Exception {
        Path dbPath = tempDir.resolve("writer-abort.db");
        SqliteStore store = new SqliteStore(dbPath.toString());
        SqliteIndexWriter writer = new SqliteIndexWriter(store);

        writer.saveBookIndex(new BookMetadata(1, "Kept Book", "Author", "en", 1900),
                Map.of("keep", List.of(1)));

        RebuildSession session = writer.beginRebuild();
        session.saveBookIndex(new BookMetadata(99, "Discarded", "Author", "en", 2020),
                Map.of("discard", List.of(1)));
        session.abort();

        assertEquals(1, writer.indexedBooksCount());
        SqliteSearchBackend reader = new SqliteSearchBackend(dbPath.toString(), 1);
        try {
            assertEquals(1, reader.search("keep", null, null, null, 0, 10).total());
            assertTrue(reader.getBookById(99).isEmpty());
        } finally {
            reader.close();
        }
    }
}
