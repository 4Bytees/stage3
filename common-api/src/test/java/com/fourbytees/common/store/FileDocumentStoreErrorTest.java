package com.fourbytees.common.store;

import com.fourbytees.common.error.StorageException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FileDocumentStoreErrorTest {
    @TempDir
    Path tempDir;

    @Test
    void throwsStorageExceptionWhenBasePathIsNotADirectory() throws Exception {
        Path regularFile = tempDir.resolve("not-a-directory.txt");
        Files.writeString(regularFile, "corrupt base path");
        FileDocumentStore store = new FileDocumentStore(regularFile);

        assertThrows(StorageException.class, () -> store.exists(1));
        assertThrows(StorageException.class, () -> store.get(1));
        assertThrows(StorageException.class, () -> store.isPublished(1));
        assertThrows(StorageException.class, () -> store.markPublished(1));
    }

    @Test
    void throwsStorageExceptionWhenHeaderFileIsMissingForCompletedBook() throws Exception {
        Path dayHour = tempDir.resolve("20250101").resolve("12");
        Files.createDirectories(dayHour);
        Files.writeString(dayHour.resolve("42.done"), "READY");

        FileDocumentStore store = new FileDocumentStore(tempDir);
        assertThrows(StorageException.class, () -> store.get(42));
    }

    @Test
    void rejectsNonPositiveBookIdsAndIgnoresStrayNonNumericDoneFiles() throws Exception {
        FileDocumentStore store = new FileDocumentStore(tempDir);
        assertThrows(IllegalArgumentException.class, () -> store.saveIfAbsent(0, "h", "b", "n"));
        assertThrows(IllegalArgumentException.class, () -> store.exists(-5));
        assertThrows(IllegalArgumentException.class, () -> store.get(-1));

        Path dir = tempDir.resolve("20250101").resolve("12");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("notes.done"), "stray");
        Files.writeString(dir.resolve("7.done"), "READY");
        assertEquals(java.util.List.of(7), store.listIds());
    }
}
