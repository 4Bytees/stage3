package com.fourbytees.common.testing;

import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class InMemoryIndexWriter implements IndexWriter {
    private final Map<Integer, BookMetadata> books = new HashMap<>();
    private final Map<Integer, Map<String, List<Integer>>> postings = new HashMap<>();
    public final AtomicInteger writes = new AtomicInteger();
    private volatile boolean failNextWrite;

    public void failNextWrite() { this.failNextWrite = true; }

    @Override
    public synchronized void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> newPostings) throws Exception {
        writes.incrementAndGet();
        if (failNextWrite) {
            failNextWrite = false;
            throw new IllegalStateException("simulated index failure");
        }
        books.put(meta.bookId(), meta);
        postings.put(meta.bookId(), new HashMap<>(newPostings));
    }

    public synchronized Map<Integer, BookMetadata> books() { return new HashMap<>(books); }

    public synchronized List<Integer> positions(int bookId, String term) {
        Map<String, List<Integer>> p = postings.get(bookId);
        return p == null ? null : p.get(term);
    }

    @Override
    public RebuildSession beginRebuild() {
        Map<Integer, BookMetadata> newBooks = new HashMap<>();
        Map<Integer, Map<String, List<Integer>>> newPostings = new HashMap<>();
        return new RebuildSession() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> p) {
                newBooks.put(meta.bookId(), meta);
                newPostings.put(meta.bookId(), new HashMap<>(p));
            }

            @Override
            public void commit() {
                synchronized (InMemoryIndexWriter.this) {
                    books.clear();
                    postings.clear();
                    books.putAll(newBooks);
                    postings.putAll(newPostings);
                }
            }

            @Override
            public void abort() {
                newBooks.clear();
                newPostings.clear();
            }
        };
    }

    @Override
    public synchronized int indexedBooksCount() { return books.size(); }

    @Override
    public double sizeMb() { return 0.0; }
}
