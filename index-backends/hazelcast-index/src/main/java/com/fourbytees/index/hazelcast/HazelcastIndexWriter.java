package com.fourbytees.index.hazelcast;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.PartitionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Distributed {@link IndexWriter} for Design B.
 *
 * <p>Mutates term postings directly on primary partition owners (and synchronous backups) using
 * {@link UpsertPostingsEntryProcessor} and {@link RemoveBookPostingsEntryProcessor} without global
 * term locks or the Hazelcast CP subsystem.</p>
 */
public final class HazelcastIndexWriter implements IndexWriter {
    private static final Logger log = LoggerFactory.getLogger(HazelcastIndexWriter.class);
    private static final long BOOK_LOCK_LEASE_MS = 60_000L;

    public record BookMutationSummary(
            int bookId,
            long generation,
            int termsUpserted,
            int staleTermsRemoved,
            Set<Integer> partitionsTouched,
            Map<String, Integer> mutationsByOwnerNode,
            Map<String, String> memberUuidsByNode,
            long elapsedMs
    ) {}

    private final String localNodeId;
    private final HazelcastIndexStore store;
    private final HazelcastIndexDiagnostics diagnostics;

    public HazelcastIndexWriter(String localNodeId, HazelcastIndexStore store, HazelcastIndexDiagnostics diagnostics) {
        this.localNodeId = localNodeId;
        this.store = store;
        this.diagnostics = diagnostics;
    }

    @Override
    public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
        upsertBook(meta, postings);
    }

    /**
     * Indexes (or idempotently re-indexes) {@code meta} into the active generation and returns
     * detailed partition/member execution provenance.
     */
    public BookMutationSummary upsertBook(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
        Objects.requireNonNull(meta, "BookMetadata must not be null");
        try {
            return writeBookToGeneration(store.activeGeneration(), meta, postings, true);
        } catch (StorageException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new StorageException("Hazelcast index upsert failed for book " + meta.bookId(), e);
        }
    }

    /**
     * Removes {@code bookId} and all of its postings/facets from the active generation cleanly,
     * deleting any term entry whose posting list becomes empty.
     */
    public BookMutationSummary deleteBook(int bookId) {
        long generation = store.activeGeneration();
        long t0 = System.nanoTime();
        IMap<Integer, StoredBook> booksMap = store.booksMap(generation);
        IMap<Integer, Set<String>> bookTermsMap = store.bookTermsMap(generation);
        IMap<String, TermPostings> postingsMap = store.postingsMap(generation);
        IMap<String, Integer> languagesMap = store.languagesMap(generation);
        IMap<Integer, Integer> yearsMap = store.yearsMap(generation);

        List<MutationReceipt> receipts = new ArrayList<>();
        booksMap.lock(bookId, BOOK_LOCK_LEASE_MS, TimeUnit.MILLISECONDS);
        try {
            StoredBook oldBook = booksMap.remove(bookId);
            Set<String> oldTerms = bookTermsMap.remove(bookId);
            if (oldTerms != null && !oldTerms.isEmpty()) {
                receipts.addAll(removeTermsPartitioned(postingsMap, bookId, oldTerms));
            }
            if (oldBook != null) {
                String oldLang = normalizeFacetLanguage(oldBook.language());
                if (oldLang != null) {
                    languagesMap.executeOnKey(oldLang, new RefCountDeltaEntryProcessor<>(-1));
                }
                Integer oldYear = normalizeFacetYear(oldBook.year());
                if (oldYear != null) {
                    yearsMap.executeOnKey(oldYear, new RefCountDeltaEntryProcessor<>(-1));
                }
            }
        } finally {
            unlockQuietly(booksMap, bookId);
        }

        BookMutationSummary summary = summarize(bookId, generation, 0, receipts.size(), receipts, t0);
        log.info("HZ_INDEX_DELETE coordinatorNode={} bookId={} gen={} termsRemoved={} partitions={} ownerMutations={} elapsedMs={}",
                localNodeId, bookId, generation, summary.staleTermsRemoved(),
                summary.partitionsTouched().size(), summary.mutationsByOwnerNode(), summary.elapsedMs());
        return summary;
    }

    @Override
    public RebuildSession beginRebuild() {
        final long stagingGen = store.allocateNextGeneration();
        store.clearGeneration(stagingGen);
        final AtomicBoolean finished = new AtomicBoolean(false);
        log.info("HZ_INDEX_REBUILD_BEGIN coordinatorNode={} stagingGeneration={} activeGeneration={}",
                localNodeId, stagingGen, store.activeGeneration());

        return new RebuildSession() {
            @Override
            public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception {
                if (finished.get()) {
                    throw new IllegalStateException("RebuildSession for generation " + stagingGen + " is already closed");
                }
                writeBookToGeneration(stagingGen, meta, postings, true);
            }

            @Override
            public void commit() {
                if (!finished.compareAndSet(false, true)) {
                    throw new IllegalStateException("RebuildSession for generation " + stagingGen + " was already finalized");
                }
                long previousGen = store.switchActiveGeneration(stagingGen);
                diagnostics.clearCriticalLossOnRebuild();
                log.info("HZ_INDEX_REBUILD_COMMIT coordinatorNode={} newActiveGeneration={} previousGeneration={}",
                        localNodeId, stagingGen, previousGen);
                if (previousGen != stagingGen) {
                    store.destroyGeneration(previousGen);
                }
            }

            @Override
            public void abort() {
                if (finished.compareAndSet(false, true)) {
                    log.warn("HZ_INDEX_REBUILD_ABORT coordinatorNode={} abortedGeneration={} activeGenerationRemains={}",
                            localNodeId, stagingGen, store.activeGeneration());
                    store.destroyGeneration(stagingGen);
                }
            }
        };
    }

    @Override
    public int indexedBooksCount() {
        return store.booksCount();
    }

    @Override
    public double sizeMb() {
        return store.sizeMb();
    }

    private BookMutationSummary writeBookToGeneration(long generation, BookMetadata meta,
                                                      Map<String, List<Integer>> postings,
                                                      boolean lockBook) {
        Objects.requireNonNull(meta, "BookMetadata must not be null");
        long t0 = System.nanoTime();
        int bookId = meta.bookId();

        Map<String, Integer> newTermFreqs = new HashMap<>();
        if (postings != null) {
            for (Map.Entry<String, List<Integer>> e : postings.entrySet()) {
                String term = e.getKey();
                List<Integer> positions = e.getValue();
                if (term != null && !term.isEmpty() && positions != null && !positions.isEmpty()) {
                    newTermFreqs.put(term, positions.size());
                }
            }
        }

        IMap<Integer, StoredBook> booksMap = store.booksMap(generation);
        IMap<Integer, Set<String>> bookTermsMap = store.bookTermsMap(generation);
        IMap<String, TermPostings> postingsMap = store.postingsMap(generation);
        IMap<String, Integer> languagesMap = store.languagesMap(generation);
        IMap<Integer, Integer> yearsMap = store.yearsMap(generation);

        List<MutationReceipt> allReceipts = new ArrayList<>(newTermFreqs.size());
        int staleRemovedCount = 0;

        if (lockBook) {
            booksMap.lock(bookId, BOOK_LOCK_LEASE_MS, TimeUnit.MILLISECONDS);
        }
        try {
            StoredBook previousBook = booksMap.get(bookId);
            Set<String> previousTerms = bookTermsMap.get(bookId);

            // Publish metadata before postings so concurrent readers always find metadata for any visible posting.
            booksMap.set(bookId, StoredBook.fromMetadata(meta));

            if (!newTermFreqs.isEmpty()) {
                allReceipts.addAll(upsertTermsPartitioned(postingsMap, bookId, newTermFreqs));
            }

            if (previousTerms != null && !previousTerms.isEmpty()) {
                Set<String> staleTerms = new HashSet<>();
                for (String oldTerm : previousTerms) {
                    if (!newTermFreqs.containsKey(oldTerm)) {
                        staleTerms.add(oldTerm);
                    }
                }
                if (!staleTerms.isEmpty()) {
                    staleRemovedCount = staleTerms.size();
                    allReceipts.addAll(removeTermsPartitioned(postingsMap, bookId, staleTerms));
                }
            }

            if (newTermFreqs.isEmpty()) {
                bookTermsMap.delete(bookId);
            } else {
                bookTermsMap.set(bookId, new HashSet<>(newTermFreqs.keySet()));
            }

            updateFacets(languagesMap, yearsMap, previousBook, meta);
        } finally {
            if (lockBook) {
                unlockQuietly(booksMap, bookId);
            }
        }

        diagnostics.recordBookMutations(allReceipts);
        BookMutationSummary summary = summarize(bookId, generation, newTermFreqs.size(), staleRemovedCount, allReceipts, t0);
        log.info("HZ_INDEX_MUTATION coordinatorNode={} bookId={} gen={} termsUpserted={} staleTermsRemoved={} partitions={} ownerMutations={} ownerUuids={} elapsedMs={}",
                localNodeId, bookId, generation, summary.termsUpserted(), summary.staleTermsRemoved(),
                summary.partitionsTouched().size(), summary.mutationsByOwnerNode(), summary.memberUuidsByNode(),
                summary.elapsedMs());
        return summary;
    }

    private List<MutationReceipt> upsertTermsPartitioned(IMap<String, TermPostings> postingsMap,
                                                         int bookId,
                                                         Map<String, Integer> termFreqs) {
        PartitionService ps = store.hazelcast().getPartitionService();
        Map<Integer, Map<String, Integer>> byPartition = new HashMap<>();
        for (Map.Entry<String, Integer> entry : termFreqs.entrySet()) {
            int pid = ps.getPartition(entry.getKey()).getPartitionId();
            byPartition.computeIfAbsent(pid, k -> new HashMap<>()).put(entry.getKey(), entry.getValue());
        }

        List<CompletableFuture<Map<String, MutationReceipt>>> stages = new ArrayList<>(byPartition.size());
        for (Map<String, Integer> partitionFreqs : byPartition.values()) {
            Set<String> keys = new HashSet<>(partitionFreqs.keySet());
            UpsertPostingsEntryProcessor processor = new UpsertPostingsEntryProcessor(bookId, partitionFreqs);
            stages.add(postingsMap.submitToKeys(keys, processor).toCompletableFuture());
        }
        return awaitReceipts(stages, termFreqs.size());
    }

    private List<MutationReceipt> removeTermsPartitioned(IMap<String, TermPostings> postingsMap,
                                                         int bookId,
                                                         Set<String> staleTerms) {
        PartitionService ps = store.hazelcast().getPartitionService();
        Map<Integer, Set<String>> byPartition = new HashMap<>();
        for (String term : staleTerms) {
            int pid = ps.getPartition(term).getPartitionId();
            byPartition.computeIfAbsent(pid, k -> new HashSet<>()).add(term);
        }

        RemoveBookPostingsEntryProcessor remover = new RemoveBookPostingsEntryProcessor(bookId);
        List<CompletableFuture<Map<String, MutationReceipt>>> stages = new ArrayList<>(byPartition.size());
        for (Set<String> keys : byPartition.values()) {
            stages.add(postingsMap.submitToKeys(keys, remover).toCompletableFuture());
        }
        return awaitReceipts(stages, staleTerms.size());
    }

    private static List<MutationReceipt> awaitReceipts(List<CompletableFuture<Map<String, MutationReceipt>>> stages,
                                                       int expectedSize) {
        List<MutationReceipt> out = new ArrayList<>(expectedSize);
        for (CompletableFuture<Map<String, MutationReceipt>> stage : stages) {
            try {
                Map<String, MutationReceipt> batch = stage.join();
                if (batch != null) {
                    out.addAll(batch.values());
                }
            } catch (CompletionException e) {
                if (e.getCause() instanceof RuntimeException re) {
                    throw re;
                }
                throw e;
            }
        }
        return out;
    }

    private static void updateFacets(IMap<String, Integer> languagesMap,
                                     IMap<Integer, Integer> yearsMap,
                                     StoredBook previousBook,
                                     BookMetadata newMeta) {
        String oldLang = normalizeFacetLanguage(previousBook != null ? previousBook.language() : null);
        String newLang = normalizeFacetLanguage(newMeta.language());
        if (!Objects.equals(oldLang, newLang)) {
            if (oldLang != null) {
                languagesMap.executeOnKey(oldLang, new RefCountDeltaEntryProcessor<>(-1));
            }
            if (newLang != null) {
                languagesMap.executeOnKey(newLang, new RefCountDeltaEntryProcessor<>(1));
            }
        }

        Integer oldYear = normalizeFacetYear(previousBook != null ? previousBook.year() : null);
        Integer newYear = normalizeFacetYear(newMeta.year());
        if (!Objects.equals(oldYear, newYear)) {
            if (oldYear != null) {
                yearsMap.executeOnKey(oldYear, new RefCountDeltaEntryProcessor<>(-1));
            }
            if (newYear != null) {
                yearsMap.executeOnKey(newYear, new RefCountDeltaEntryProcessor<>(1));
            }
        }
    }

    private static String normalizeFacetLanguage(String lang) {
        return (lang != null && !lang.isEmpty()) ? lang : null;
    }

    private static Integer normalizeFacetYear(Integer year) {
        return (year != null && year > 0) ? year : null;
    }

    private static BookMutationSummary summarize(int bookId, long generation, int upserted, int removed,
                                                 List<MutationReceipt> receipts, long startNano) {
        Set<Integer> partitions = new TreeSet<>();
        Map<String, Integer> byNode = new TreeMap<>();
        Map<String, String> uuidsByNode = new TreeMap<>();
        for (MutationReceipt r : receipts) {
            if (r == null) continue;
            if (r.partitionId() >= 0) {
                partitions.add(r.partitionId());
            }
            byNode.merge(r.ownerNodeId(), 1, Integer::sum);
            uuidsByNode.putIfAbsent(r.ownerNodeId(), r.ownerMemberUuid());
        }
        long elapsedMs = Math.max(0L, (System.nanoTime() - startNano) / 1_000_000L);
        return new BookMutationSummary(
                bookId,
                generation,
                upserted,
                removed,
                Collections.unmodifiableSet(partitions),
                Collections.unmodifiableMap(byNode),
                Collections.unmodifiableMap(uuidsByNode),
                elapsedMs
        );
    }

    private static void unlockQuietly(IMap<Integer, StoredBook> booksMap, int bookId) {
        try {
            booksMap.unlock(bookId);
        } catch (RuntimeException e) {
            log.warn("Could not unlock book {} (lease expired?): {}", bookId, e.toString());
        }
    }
}
