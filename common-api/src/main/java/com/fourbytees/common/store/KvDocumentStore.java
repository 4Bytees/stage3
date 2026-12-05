package com.fourbytees.common.store;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryStore;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.KeyValueStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class KvDocumentStore implements DocumentStore {
    private final KeyValueStore<Integer, DocumentRecord> store;
    private final KeyValueStore<Integer, Boolean> unpublishedIds;
    private final String description;

    public KvDocumentStore(KeyValueStore<Integer, DocumentRecord> store, String description) {
        this(store, new InMemoryStore<>(), description);
    }

    public KvDocumentStore(Coordination coordination, String description) {
        this(coordination.map(SystemConstants.MAP_DOCUMENTS),
                coordination.map(SystemConstants.MAP_UNPUBLISHED_DOCS),
                description);
    }

    public KvDocumentStore(KeyValueStore<Integer, DocumentRecord> store,
                           KeyValueStore<Integer, Boolean> unpublishedIds,
                           String description) {
        this.store = store;
        this.unpublishedIds = unpublishedIds;
        this.description = description;
    }

    @Override
    public boolean saveIfAbsent(int bookId, String header, String body, String storedBy) {
        DocumentRecord record = new DocumentRecord(bookId, header, body, System.currentTimeMillis(), storedBy, false);
        if (store.putIfAbsent(bookId, record) == null) {
            unpublishedIds.put(bookId, Boolean.TRUE);
            return true;
        }
        return false;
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
            if (current == null) {
                unpublishedIds.remove(bookId);
                return;
            }
            if (current.published()) {
                unpublishedIds.remove(bookId);
                return;
            }
            if (store.replace(bookId, current, current.asPublished())) {
                unpublishedIds.remove(bookId);
                return;
            }
        }
    }

    @Override
    public List<Integer> listUnpublishedIds() {
        List<Integer> ids = new ArrayList<>(unpublishedIds.keys());
        Collections.sort(ids);
        return ids;
    }

    @Override
    public String describe() {
        return description;
    }
}
