package com.fourbytees.indexing.service;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.events.BookIndexed;
import com.fourbytees.common.model.BookClaim;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.common.parser.HeaderParser;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DistributedLock;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexVersion;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.spi.KeyedLock;
import com.fourbytees.indexing.config.IndexingConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public class IndexingOrchestrator implements IndexRebuilder.BookSource {
    private static final Logger log = LoggerFactory.getLogger(IndexingOrchestrator.class);

    private final IndexingConfig config;
    private final DocumentStore documents;
    private final IndexWriter writer;
    private final KeyValueStore<Integer, String> bookState;
    private final KeyValueStore<Integer, BookClaim> bookClaims;
    private final KeyedLock stateLock;
    private final DistributedLock writerLock;
    private final IndexVersion indexVersion;
    private final BookIndexedPublisher publisher;
    private final TaskLedger ledger;
    private final String claimantId;

    public IndexingOrchestrator(IndexingConfig config, Coordination coordination, DocumentStore documents,
                                IndexWriter writer, BookIndexedPublisher publisher, TaskLedger ledger,
                                String claimantId) {
        this.config = config;
        this.documents = documents;
        this.writer = writer;
        this.bookState = coordination.map(SystemConstants.MAP_BOOK_STATE);
        this.bookClaims = coordination.map(SystemConstants.MAP_BOOK_CLAIMS);
        this.stateLock = coordination.keyedLock(SystemConstants.MAP_BOOK_STATE);
        this.writerLock = coordination.exclusiveLock(SystemConstants.LOCK_INDEX_WRITER, config.writerLockLeaseMs);
        this.indexVersion = coordination.indexVersion();
        this.publisher = publisher;
        this.ledger = ledger;
        this.claimantId = claimantId == null ? UUID.randomUUID().toString() : claimantId;
    }

    public int flushPendingEvents() {
        return publisher.flushPending(config.outboxMinAgeMs);
    }

    public boolean indexBook(int bookId, boolean force) throws Exception {
        if (!force) {
            return indexDownloadedBook(bookId) == IndexingResult.INDEXED;
        }
        bookState.put(bookId, SystemConstants.STATE_INDEXING);
        try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_INDEX, bookId)) {
            try {
                processBook(bookId, false);
            } catch (Exception e) {
                scope.fail(e.toString());
                throw e;
            }
        }
        return true;
    }

    public IndexingResult indexDownloadedBook(int bookId) throws Exception {
        IndexingResult claim = claimBook(bookId);
        if (claim != IndexingResult.INDEXED) {
            return claim;
        }
        try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_INDEX, bookId)) {
            try {
                processBook(bookId, true);
                return IndexingResult.INDEXED;
            } catch (Exception e) {
                scope.fail(e.toString());
                removeOwnClaim(bookId);
                throw e;
            }
        }
    }

    private IndexingResult claimBook(int bookId) {
        stateLock.lock(bookId);
        try {
            String current = bookState.get(bookId);
            if (SystemConstants.STATE_INDEXED.equals(current)) {
                log.info("Book {} is already indexed; duplicate delivery can be acknowledged.", bookId);
                return IndexingResult.ALREADY_INDEXED;
            }
            long now = System.currentTimeMillis();

            boolean claimable = SystemConstants.STATE_DOWNLOADED.equals(current)
                    || (current == null && documents.exists(bookId));
            if (claimable) {
                bookState.put(bookId, SystemConstants.STATE_INDEXING);
                bookClaims.put(bookId, new BookClaim(claimantId, now));
                log.info("Book {} claimed by {}.", bookId, claimantId);
                return IndexingResult.INDEXED;
            }
            if (SystemConstants.STATE_INDEXING.equals(current)) {
                BookClaim claim = bookClaims.get(bookId);
                if (isRecent(claim, now)) {
                    log.info("Book {} has a recent claim owned by {}; redelivery required.", bookId, claim.claimantId());
                    return IndexingResult.RETRY_LATER;
                }
                bookClaims.put(bookId, new BookClaim(claimantId, now));
                log.warn("Taking over expired or missing claim for book {}; new claimant {}.", bookId, claimantId);
                return IndexingResult.INDEXED;
            }
            log.warn("Book {} cannot be claimed from state {}; redelivery required.", bookId, current);
            return IndexingResult.RETRY_LATER;
        } finally {
            stateLock.unlock(bookId);
        }
    }

    private boolean isRecent(BookClaim claim, long now) {
        if (claim == null) return false;
        return Math.max(0L, now - claim.claimedAtMs()) < config.indexingTimeoutMs;
    }

    private void processBook(int bookId, boolean ownsClaim) throws Exception {
        ParsedBook parsed = parseBook(bookId);
        long newVersion;
        BookIndexed event;

        writerLock.lock();
        try {
            writer.saveBookIndex(parsed.metadata(), parsed.postings());
            newVersion = indexVersion.increment();
            event = new BookIndexed(UUID.randomUUID().toString(), bookId, newVersion, Instant.now().toString());
            publisher.record(event);
            bookState.put(bookId, SystemConstants.STATE_INDEXED);
            if (ownsClaim) removeOwnClaim(bookId);
        } finally {
            unlockQuietly(writerLock);
        }
        publisher.publish(event);
        log.info("Book {} indexed. Published version: {}.", bookId, newVersion);
    }

    static void unlockQuietly(DistributedLock lock) {
        try {
            lock.unlock();
        } catch (RuntimeException e) {
            log.warn("Could not release lock (lease expired?): {}", e.toString());
        }
    }

    @Override
    public ParsedBook parseBook(int bookId) throws Exception {
        DocumentRecord record = documents.get(bookId).orElseThrow(
                () -> new NoSuchFileException("No document stored for book " + bookId));
        BookMetadata metadata = HeaderParser.parse(bookId, record.header());
        BodyTokenizer.TokenizedResult tokenized = BodyTokenizer.tokenize(record.body());
        return new ParsedBook(metadata, tokenized.postings());
    }

    @Override
    public List<Integer> listReadyBookIds() throws IOException {
        return documents.listIds();
    }

    private void removeOwnClaim(int bookId) {
        BookClaim current = bookClaims.get(bookId);
        if (current != null && claimantId.equals(current.claimantId())) {
            bookClaims.remove(bookId, current);
        }
    }

    public String claimantId() {
        return claimantId;
    }
}
