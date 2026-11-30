package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.common.testing.InMemoryIndexWriter;
import com.fourbytees.indexing.config.IndexingConfig;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class IndexingFixture {
    public final InMemoryCoordination coord = new InMemoryCoordination();
    public final DocumentStore documents = new KvDocumentStore(coord.<Integer, DocumentRecord>map("documents"), "t");
    public final InMemoryIndexWriter writer = new InMemoryIndexWriter();
    public final List<String> published = Collections.synchronizedList(new ArrayList<>());
    public final AtomicBoolean brokerUp = new AtomicBoolean(true);
    public final IndexingConfig config = IndexingConfig.forTests();
    public final TaskLedger ledger = new TaskLedger(
            new NodeIdentity("node-1", "h", "127.0.0.1", 1, Instant.now()),
            coord.<String, LedgerEntry>map(SystemConstants.MAP_TASK_LEDGER));
    public final KeyValueStore<Integer, String> bookState = coord.map(SystemConstants.MAP_BOOK_STATE);
    public final KeyValueStore<String, String> outbox = coord.map(SystemConstants.MAP_BOOK_INDEXED_OUTBOX);
    public final BookIndexedPublisher publisher;
    public final IndexingOrchestrator orchestrator;

    public IndexingFixture() {
        JmsSupplier.Sender sender = (queue, payload, persistent) -> {
            if (!brokerUp.get()) throw new IllegalStateException("broker down");
            published.add(payload);
        };
        publisher = new BookIndexedPublisher(outbox, coord.keyedLock(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                sender, 2, 1);
        orchestrator = new IndexingOrchestrator(config, coord, documents, writer, publisher, ledger, "node-1");
    }

    public void downloaded(int bookId, String body) throws Exception {
        String header = "Title: Book " + bookId + "\nAuthor: Jane Doe\nLanguage: English\n"
                + "Release date: May 1, 1999 [eBook #" + bookId + "]\n";
        documents.saveIfAbsent(bookId, header, body, "node-1");
        bookState.put(bookId, SystemConstants.STATE_DOWNLOADED);
    }
}
