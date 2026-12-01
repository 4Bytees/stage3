package com.fourbytees.worker;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.model.CrawlTask;
import com.fourbytees.common.model.DocumentRecord;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.KeyValueStore;
import com.fourbytees.common.store.FileDocumentStore;
import com.fourbytees.common.store.KvDocumentStore;
import com.fourbytees.index.sqlite.LocalSqliteBackendFactory;
import com.fourbytees.index.sqlite.SnapshotStore;
import com.fourbytees.indexing.config.IndexingConfig;
import com.fourbytees.indexing.messaging.BookDownloadedHandler;
import com.fourbytees.indexing.role.IndexRole;
import com.fourbytees.indexing.service.BookIndexedPublisher;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.ingestion.role.CrawlRole;
import com.fourbytees.ingestion.source.BookSource;
import com.fourbytees.search.role.SearchRole;
import com.fourbytees.worker.config.WorkerConfig;
import com.fourbytees.worker.http.WorkerRoutes;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicLong;

public final class WorkerApp {
    private static final Logger log = LoggerFactory.getLogger(WorkerApp.class);

    private final WorkerConfig config;
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final JmsSupplier jms;
    private final IndexBackend backend;
    private final RoleManager roles;
    private final TaskLedger ledger;
    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final IndexRebuilder rebuilder;
    private final IndexingOrchestrator orchestrator;
    private final SearchRole searchRole;
    private final CrawlRole crawlRole;
    private final IndexRole indexRole;
    private final OutboxService outbox;
    private final SnapshotStore snapshotStore;
    private final AtomicLong lastFreshnessMs = new AtomicLong(-1L);
    private Javalin javalin;

    public WorkerApp(WorkerConfig config, NodeIdentity identity, Coordination coordination, Object clusterHandle,
                     JmsSupplier jms, BookSource bookSource) throws Exception {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.jms = jms;

        this.ledger = new TaskLedger(identity, coordination.<String, LedgerEntry>map(SystemConstants.MAP_TASK_LEDGER));
        this.documents = createDocumentStore();
        this.backend = createBackend(clusterHandle);

        LocalSqliteBackendFactory.LocalSqliteExtras sqliteExtras = backend
                .extension(LocalSqliteBackendFactory.LocalSqliteExtras.class)
                .map(LocalSqliteBackendFactory.LocalSqliteExtras.class::cast)
                .orElse(null);
        this.snapshotStore = sqliteExtras != null ? sqliteExtras.snapshotStore() : null;

        KeyValueStore<String, String> indexMeta = coordination.map(SystemConstants.MAP_INDEX_META);

        var bookState = coordination.<Integer, String>map(SystemConstants.MAP_BOOK_STATE);
        this.queue = new CrawlTaskQueue(coordination.<Integer, CrawlTask>map(SystemConstants.MAP_CRAWL_TASKS),
                config.crawlLeaseMs, config.crawlMaxAttempts);
        OutboxService outbox = new OutboxService(documents, bookState,
                coordination.keyedLock(SystemConstants.LOCKS_PUBLISH), jms.sender());
        this.crawlRole = new CrawlRole(identity, queue, bookSource, documents, outbox, ledger);

        IndexingConfig indexingConfig = new IndexingConfig();
        BookIndexedPublisher publisher = new BookIndexedPublisher(
                coordination.<String, String>map(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                coordination.keyedLock(SystemConstants.MAP_BOOK_INDEXED_OUTBOX), jms.sender(),
                indexingConfig.bookIndexedPublishAttempts, indexingConfig.bookIndexedRetryDelayMs);
        this.orchestrator = new IndexingOrchestrator(indexingConfig, coordination, documents, backend.writer(),
                publisher, ledger, identity.nodeId());

        String dbPath = sqliteExtras != null ? sqliteExtras.dbPath() : null;
        IndexRebuilder.SnapshotPublisher snapshotPublisher = (version, sourceDbPath, publishedAtMs) -> {
            indexMeta.put("publishedAt:" + version, String.valueOf(publishedAtMs));
            if (snapshotStore != null) {
                snapshotStore.publishSnapshot(version, sourceDbPath);
                snapshotStore.retainLatest(5);
            }
        };

        this.rebuilder = new IndexRebuilder(backend.writer(), coordination, orchestrator, indexingConfig.workerThreads,
                indexingConfig.writerLockLeaseMs, indexingConfig.rebuildLockLeaseMs, ledger,
                dbPath, snapshotPublisher);
        BookDownloadedHandler handler = new BookDownloadedHandler(orchestrator,
                coordination.<Integer, Integer>map(SystemConstants.MAP_BOOK_RETRIES), bookState, indexingConfig);
        this.indexRole = new IndexRole(indexingConfig, jms, handler, orchestrator);

        Runnable syncTask = sqliteExtras == null ? null : () -> {
            long published = coordination.indexVersion().current();
            long served = backend.reader().servedVersion();
            if (published > served && sqliteExtras.snapshotSyncService().syncToVersion(published)) {
                long appliedAt = sqliteExtras.sqliteReader().lastAppliedAtEpochMs();
                String rawPublishedAt = indexMeta.get("publishedAt:" + published);
                if (rawPublishedAt != null && appliedAt > 0) {
                    try {
                        long pubAt = Long.parseLong(rawPublishedAt);
                        long freshness = Math.max(0L, appliedAt - pubAt);
                        lastFreshnessMs.set(freshness);
                        log.info("Freshness for index v{} on node {}: {} ms", published, identity.nodeId(), freshness);
                    } catch (NumberFormatException ignored) {
                        // ignore malformed timestamp
                    }
                }
            }
        };
        this.searchRole = new SearchRole(syncTask, 1000L);

        this.roles = new RoleManager(identity.nodeId(),
                coordination.<String, String>map(SystemConstants.MAP_ROLE_ASSIGNMENTS));
        roles.register(crawlRole);
        roles.register(indexRole);
        roles.register(searchRole);

        this.outbox = outbox;
    }

    private DocumentStore createDocumentStore() {
        if ("file".equalsIgnoreCase(config.documentStore)) {
            return new FileDocumentStore(Path.of(config.datalakePath));
        }
        return new KvDocumentStore(coordination.<Integer, DocumentRecord>map(SystemConstants.MAP_DOCUMENTS),
                "hazelcast-imap (RAM, synchronous backups; documents are lost if every replica stops)");
    }

    private IndexBackend createBackend(Object clusterHandle) throws Exception {
        StringBuilder available = new StringBuilder();
        for (IndexBackendFactory factory : ServiceLoader.load(IndexBackendFactory.class)) {
            if (factory.name().equalsIgnoreCase(config.indexBackend)) {
                return factory.create(new BackendContext(identity.nodeId(), coordination, clusterHandle));
            }
            available.append(factory.name()).append(' ');
        }
        throw new IllegalStateException("No IndexBackendFactory named '" + config.indexBackend
                + "'. Available: " + available);
    }

    public void start() {
        javalin = Javalin.create(cfg -> cfg.showJavalinBanner = false);
        new WorkerRoutes(config, identity, coordination, roles, ledger, queue, documents, outbox, orchestrator,
                rebuilder, backend, searchRole, jms, snapshotStore, lastFreshnessMs).register(javalin);
        roles.watchAssignments();
        roles.setRoles(config.initialRoles);
        javalin.start(config.port);
        log.info("Worker {} listening on port {} with roles {} (index backend {}, documents: {})",
                identity.nodeId(), config.port, roles.activeRoles(), backend.name(), documents.describe());
    }

    public void stop() {
        try {
            roles.stopAll();
        } catch (RuntimeException e) {
            log.warn("Error stopping roles: {}", e.toString());
        }
        if (javalin != null) {
            javalin.stop();
        }
        rebuilder.shutdown();
        backend.close();
        jms.close();
    }

    public RoleManager roles() { return roles; }

    public CrawlTaskQueue queue() { return queue; }

    public DocumentStore documents() { return documents; }

    public TaskLedger ledger() { return ledger; }

    public IndexBackend backend() { return backend; }

    public int port() { return config.port; }
}