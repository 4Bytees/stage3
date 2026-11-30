package com.fourbytees.common.store;

import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.KeyValueStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class KvDocumentStore implements DocumentStore {
    private final KeyValueStore<Integer, DocumentRecord> store;
    private final String description;

    public KvDocumentStore(KeyValueStore<Integer, DocumentRecord> store, String description) {
        this.store = store;
        this.description = description;
    }

    @Override
    public boolean saveIfAbsent(int bookId, String header, String body, String storedBy) {
        DocumentRecord record = new DocumentRecord(bookId, header, body, System.currentTimeMillis(), storedBy, false);
        return store.putIfAbsent(bookId, record) == null;
    }

    @Override
    public boolean exists(int bookId) {
        return store.containsKey(bookId);
    }

    @Override
    public Optional<DocumentRecord> get(int bookId) {
        return Optional.ofNullable(store.get(bookId));
    }

    @Override
    public List<Integer> listIds() {
        List<Integer> ids = new ArrayList<>(store.keys());
        Collections.sort(ids);
        return ids;
    }

    @Override
    public boolean isPublished(int bookId) {
        DocumentRecord record = store.get(bookId);
        return record != null && record.published();
    }

    @Override
    public void markPublished(int bookId) {
        while (true) {
            DocumentRecord current = store.get(bookId);
            if (current == null || current.published()) {
                return;
            }
            if (store.replace(bookId, current, current.asPublished())) {
                return;
            }
        }
    }

    @Override
    public List<Integer> listUnpublishedIds() {
        List<Integer> ids = new ArrayList<>();
        for (DocumentRecord record : store.values()) {
            if (!record.published()) {
                ids.add(record.bookId());
            }
        }
        Collections.sort(ids);
        return ids;
    }

    @Override
    public String describe() {
        return description;
    }
}
