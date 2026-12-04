package com.fourbytees.worker;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.coord.memory.InMemoryCoordination;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.BookMetadata;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.RebuildSession;
import com.fourbytees.common.spi.SearchBackend;
import com.fourbytees.common.spi.SnapshotSupport;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.indexing.config.IndexingConfig;
import com.fourbytees.indexing.service.BookIndexedPublisher;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.search.role.SearchRole;
import com.fourbytees.worker.config.WorkerConfig;
import com.fourbytees.worker.http.WorkerRoutes;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerErrorRoutesTest {
    @TempDir
    Path tempDir;

    private final HttpClient client = HttpClient.newHttpClient();

    @Test
    void readyReturns503AndSnapshotErrorReturnsSanitizedJsonWhenStorageFails() throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        InMemoryCoordination coord = new InMemoryCoordination();
        NodeIdentity identity = new NodeIdentity("err-node", "err-host", "127.0.0.1", 1L, Instant.now());
        WorkerConfig config = new WorkerConfig(port, Set.of("search"), "local-sqlite", "hazelcast",
                tempDir.toString(), "tcp://127.0.0.1:1", 60_000, 3, false, true, 0L,
                "worker-err", "node-err", false, "localhost", 8500, "127.0.0.1", port);

        SearchBackend failingSearch = new SearchBackend() {
            @Override public SearchResult search(String q, String a, String l, Integer y, int o, int lim) {
                throw new StorageException("secret-index-storage-error");
            }
            @Override public Optional<Book> getBookById(int bookId) {
                throw new StorageException("secret-index-storage-error");
            }
            @Override public List<String> availableLanguages() {
                throw new StorageException("secret-index-storage-error");
            }
            @Override public List<Integer> availableYears() {
                throw new StorageException("secret-index-storage-error");
            }
            @Override public boolean isHealthy() { return true; }
            @Override public long servedVersion() {
                throw new StorageException("secret-served-version-error");
            }
        };

        IndexWriter failingWriter = new IndexWriter() {
            @Override public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) {
                throw new StorageException("secret-write-error");
            }
            @Override public RebuildSession beginRebuild() {
                throw new StorageException("secret-rebuild-error");
            }
            @Override public int indexedBooksCount() {
                throw new StorageException("secret-count-error");
            }
            @Override public double sizeMb() {
                throw new StorageException("secret-size-error");
            }
        };

        // Snapshot points to a directory (not a readable regular file) -> Files.newInputStream throws IOException
        Path unreadableSnapshotDir = tempDir.resolve("dir-as-snapshot");
        unreadableSnapshotDir.toFile().mkdirs();
        SnapshotSupport failingSnapshot = new SnapshotSupport() {
            @Override public String sourcePath() { return tempDir.toString(); }
            @Override public void publishSnapshot(long version, String sourcePath, long publishedAtMs, String publicBaseUrl) {}
            @Override public Optional<Path> findSnapshot(long version) {
                return version == 1L ? Optional.of(unreadableSnapshotDir) : Optional.empty();
            }
            @Override public long publishedSnapshotVersion() { return 1L; }
            @Override public Runnable createSyncTask(String nodeId, AtomicLong lastFreshnessMs) { return null; }
            @Override public long autoPublishIntervalMs() { return 0L; }
        };

        IndexBackend backend = new IndexBackend() {
            @Override public String name() { return "failing-backend"; }
            @Override public IndexWriter writer() { return failingWriter; }
            @Override public SearchBackend reader() { return failingSearch; }
            @Override public Optional<Object> extension(Class<?> type) {
                return type == SnapshotSupport.class ? Optional.of(failingSnapshot) : Optional.empty();
            }
            @Override public void close() {}
        };

        TaskLedger ledger = new TaskLedger(identity, coord.<String, LedgerEntry>map(SystemConstants.MAP_TASK_LEDGER));
        CrawlTaskQueue queue = new CrawlTaskQueue(coord.<Integer, CrawlTask>map(SystemConstants.MAP_CRAWL_TASKS), 60_000, 3);
        KvDocumentStore docs = new KvDocumentStore(coord.<Integer, DocumentRecord>map(SystemConstants.MAP_DOCUMENTS), "mem");
        OutboxService outbox = new OutboxService(docs, coord.map(SystemConstants.MAP_BOOK_STATE),
                coord.keyedLock(SystemConstants.LOCKS_PUBLISH), (q, p, pers) -> {});
        IndexingConfig idxCfg = new IndexingConfig();
        BookIndexedPublisher pub = new BookIndexedPublisher(
                coord.map(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                coord.keyedLock(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                (q, p, pers) -> {}, 1, 10);
        IndexingOrchestrator orch = new IndexingOrchestrator(idxCfg, coord, docs, failingWriter, pub, ledger, "err-node");
        IndexRebuilder rebuilder = new IndexRebuilder(failingWriter, coord, orch, 1, 5_000, 5_000, ledger);
        SearchRole searchRole = new SearchRole(null, 1000L);
        RoleManager roles = new RoleManager("err-node", coord.map(SystemConstants.MAP_ROLE_ASSIGNMENTS));
        roles.register(searchRole);
        roles.setRoles(Set.of("search"));
        JmsSupplier jms = new JmsSupplier("tcp://127.0.0.1:1");

        Javalin app = Javalin.create(cfg -> cfg.showJavalinBanner = false);
        new WorkerRoutes(config, identity, coord, roles, ledger, queue, docs, outbox, orch, rebuilder,
                backend, searchRole, jms, failingSnapshot, new AtomicLong(-1L)).register(app);
        app.start(port);
        try {
            // /ready must return 503 when servedVersion() throws StorageException
            HttpResponse<String> ready = get(port, "/ready");
            assertEquals(503, ready.statusCode(), ready.body());
            assertTrue(ready.body().contains("\"ready\":false"));
            assertFalse(ready.body().contains("secret-served-version-error"));

            // /search throwing StorageException -> 503 sanitized JSON
            HttpResponse<String> search = get(port, "/search?q=ocean");
            assertEquals(503, search.statusCode(), search.body());
            assertTrue(search.body().contains("Service Unavailable"));
            assertFalse(search.body().contains("secret-index-storage-error"));

            // /internal/snapshot/-1 -> 400 Bad Request
            HttpResponse<String> negSnap = get(port, "/internal/snapshot/-1");
            assertEquals(400, negSnap.statusCode(), negSnap.body());

            // /books/-5 -> 400 Bad Request
            HttpResponse<String> negBook = get(port, "/books/-5");
            assertEquals(400, negBook.statusCode(), negBook.body());

            // /internal/snapshot/1 failing IO -> 500 sanitized JSON (no path/exception leak)
            HttpResponse<String> snap = get(port, "/internal/snapshot/1");
            assertEquals(500, snap.statusCode(), snap.body());
            assertTrue(snap.body().contains("Internal server error"));
            assertFalse(snap.body().contains("dir-as-snapshot"));

            // /internal/diagnostics/cluster on non-Hazelcast backend -> coherent 200 JSON (Design A parity)
            HttpResponse<String> diag = get(port, "/internal/diagnostics/cluster");
            assertEquals(200, diag.statusCode(), diag.body());
            assertTrue(diag.headers().firstValue("Content-Type").orElse("").contains("application/json"));
            assertTrue(diag.body().contains("\"indexBackend\":\"failing-backend\""));
            assertTrue(diag.body().contains("\"partition_count\":0"));
            assertTrue(diag.body().contains("\"crawl_queue\""));
        } finally {
            app.stop();
            rebuilder.shutdown();
            roles.stopAll();
        }
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .GET().build();
        return client.send(req, HttpResponse.BodyHandlers.ofString());
    }
}
