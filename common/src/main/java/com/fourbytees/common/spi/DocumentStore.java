package com.fourbytees.common.spi;

import com.fourbytees.common.model.DocumentRecord;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

public interface DocumentStore {

    boolean saveIfAbsent(int bookId, String header, String body, String storedBy) throws IOException;

    boolean exists(int bookId);

    Optional<DocumentRecord> get(int bookId);

    List<Integer> listIds();

    boolean isPublished(int bookId);

    void markPublished(int bookId);

    List<Integer> listUnpublishedIds();

    String describe();
}
