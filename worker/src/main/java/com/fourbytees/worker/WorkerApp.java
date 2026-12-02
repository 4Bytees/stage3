package com.fourbytees.worker;

import com.fourbytees.common.config.Env;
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
import com.fourbytees.index.sqlite.SnapshotSyncService;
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
import com.fourbytees.worker.discovery.ConsulServiceRegistrar;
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
    private final ConsulServiceRegistrar consulRegistrar;
    private boolean consulRegistered;
    private final long publishIntervalMs;
    private final KeyValueStore<String, String> indexMetaRef;
    private java.util.concurrent.ScheduledExecutorService publishLoop;
    private Javalin javalin;

    public WorkerApp(WorkerConfig config, NodeIdentity identity, Coordination coordination, Object clusterHandle,
                     JmsSupplier jms, BookSource bookSource) throws Exception {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.jms = jms;
        if (!config.strictReady) {
            log.warn("READY_STRICT=false is deprecated and does not disable index-version readiness checks");
        }
        this.consulRegistrar = config.consulEnabled
                ? new ConsulServiceRegistrar(config.consulHost, config.consulPort,
                "search-worker", effectiveWorkerId(), config.advertiseHost, config.advertisePort)
                : null;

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
                coordination.keyedLock(SystemConstants.LOCKS_PUBLISH), jms.sender(),
                effectiveWorkerId(), effectiveNodeHost());
        this.crawlRole = new CrawlRole(identity, queue, bookSource, documents, outbox, ledger,
                effectiveWorkerId(), effectiveNodeHost());

        IndexingConfig indexingConfig = new IndexingConfig();
        BookIndexedPublisher publisher = new BookIndexedPublisher(
                coordination.<String, String>map(SystemConstants.MAP_BOOK_INDEXED_OUTBOX),
                coordination.keyedLock(SystemConstants.MAP_BOOK_INDEXED_OUTBOX), jms.sender(),
                indexingConfig.bookIndexedPublishAttempts, indexingConfig.bookIndexedRetryDelayMs);
        this.orchestrator = new IndexingOrchestrator(indexingConfig, coordination, documents, backend.writer(),
                publisher, ledger, identity.nodeId());

        String dbPath = sqliteExtras != null ? sqliteExtras.dbPath() : null;
        final SnapshotStore store = this.snapshotStore;
        final String publicUrl = Env.get("SNAPSHOT_PUBLIC_URL", "http://" + identity.nodeId() + ":" + config.port);

        // Publisher side (runs inside IndexRebuilder, under the writer lock, BEFORE the version counter moves):
        // build metadata_vN.db -> announce it (url|sha256|size) -> publish "snapshot version" N.
        IndexRebuilder.SnapshotPublisher snapshotPublisher = (version, sourceDbPath, publishedAtMs) -> {
            if (store == null || sqliteExtras == null) return;
            store.publishSnapshot(version, sourceDbPath);
            store.retainLatest(5);
            String sha = store.sha256Of(version).orElse("");
            indexMeta.put(SystemConstants.SNAPSHOT_ANNOUNCE_PREFIX + version,
                    publicUrl + "/internal/snapshot/" + version + "|" + sha + "|" + store.size(version));
            indexMeta.put(SystemConstants.SNAPSHOT_PUBLISHED_AT_PREFIX + version, String.valueOf(publishedAtMs));
            indexMeta.put(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY, String.valueOf(version));
            // this node's file is exactly that snapshot, so it already serves version N
            sqliteExtras.sqliteReader().markServedVersion(version);
        };

        this.rebuilder = new IndexRebuilder(backend.writer(), coordination, orchestrator, indexingConfig.workerThreads,
                indexingConfig.writerLockLeaseMs, indexingConfig.rebuildLockLeaseMs, ledger,
                dbPath, snapshotPublisher);
        BookDownloadedHandler handler = new BookDownloadedHandler(orchestrator,
                coordination.<Integer, Integer>map(SystemConstants.MAP_BOOK_RETRIES), bookState, indexingConfig,
                effectiveWorkerId(), effectiveNodeHost());
        this.indexRole = new IndexRole(indexingConfig, jms, handler, orchestrator);

        // Consumer side: resolve where to download version N from, via the announcement in Hazelcast.
        if (sqliteExtras != null) {
            sqliteExtras.snapshotSyncService().setResolver(v -> {
                String raw = indexMeta.get(SystemConstants.SNAPSHOT_ANNOUNCE_PREFIX + v);
                if (raw == null) return null;
                String[] p = raw.split("\\|", -1);
                try {
                    return new SnapshotSyncService.Announcement(p[0],
                            p.length > 1 && !p[1].isBlank() ? p[1] : null,
                            p.length > 2 ? Long.parseLong(p[2]) : -1L);
                } catch (RuntimeException e) {
                    return null;
                }
            });
        }

        Runnable syncTask = sqliteExtras == null ? null : () -> {
            long target = snapshotVersion(indexMeta);
            long served = backend.reader().servedVersion();
            if (target > served && sqliteExtras.snapshotSyncService().syncToVersion(target)) {
                long appliedAt = sqliteExtras.sqliteReader().lastAppliedAtEpochMs();
                String rawPublishedAt = indexMeta.get(SystemConstants.SNAPSHOT_PUBLISHED_AT_PREFIX + target);
                if (rawPublishedAt != null && appliedAt > 0) {
                    try {
                        // NOTE: compares clocks of two machines; report the clock skew in the benchmark notes.
                        long freshness = Math.max(0L, appliedAt - Long.parseLong(rawPublishedAt));
                        lastFreshnessMs.set(freshness);
                        log.info("FRESHNESS version={} node={} ms={}", target, identity.nodeId(), freshness);
                    } catch (NumberFormatException ignored) {
                        // ignore malformed timestamp
                    }
                }
            }
        };
        this.searchRole = new SearchRole(syncTask, 1000L);

        // Optional automatic publisher: every PUBLISH_INTERVAL_MS, if books were indexed since the last snapshot,
        // rebuild + publish. The rebuild lock guarantees a single publisher in the whole cluster.
        this.publishIntervalMs = sqliteExtras == null ? 0L : Env.getLong("PUBLISH_INTERVAL_MS", 0L);
        this.indexMetaRef = indexMeta;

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
        if (consulRegistrar != null) {
            consulRegistrar.register();
            consulRegistered = true;
        }
        startPublishLoop();
        log.info("Worker {} listening on port {} with roles {} (index backend {}, documents: {})",
                effectiveWorkerId(), config.port, roles.activeRoles(), backend.name(), documents.describe());
    }

    private static long snapshotVersion(KeyValueStore<String, String> indexMeta) {
        String raw = indexMeta.get(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY);
        if (raw == null) return 0L;
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private void startPublishLoop() {
        if (publishIntervalMs <= 0) return;
        publishLoop = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "snapshot-publisher");
            t.setDaemon(true);
            return t;
        });
        publishLoop.scheduleWithFixedDelay(() -> {
            try {
                if (!roles.isActive(SystemConstants.ROLE_INDEX)) return;
                if (coordination.indexVersion().current() <= snapshotVersion(indexMetaRef)) return;
                rebuilder.rebuild();
            } catch (IndexRebuilder.RebuildInProgressException e) {
                // another node is publishing: fine
            } catch (Exception e) {
                log.warn("Automatic snapshot publication failed: {}", e.toString());
            }
        }, publishIntervalMs, publishIntervalMs, java.util.concurrent.TimeUnit.MILLISECONDS);
        log.info("Automatic snapshot publisher every {} ms", publishIntervalMs);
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
        if (publishLoop != null) publishLoop.shutdownNow();
        rebuilder.shutdown();
        backend.close();
        jms.close();
        if (consulRegistered) {
            try {
                consulRegistrar.deregister();
            } catch (RuntimeException e) {
                log.warn("Could not deregister worker {} from Consul: {}", effectiveWorkerId(), e.toString());
            }
            consulRegistered = false;
        }
    }

    private String effectiveWorkerId() {
        return config.workerId.isBlank() ? identity.nodeId() : config.workerId;
    }

    private String effectiveNodeHost() {
        if (!config.nodeHost.isBlank()) return config.nodeHost;
        return identity.address() == null || identity.address().isBlank() ? identity.hostname() : identity.address();
    }

    public RoleManager roles() { return roles; }

    public CrawlTaskQueue queue() { return queue; }

    public DocumentStore documents() { return documents; }

    public TaskLedger ledger() { return ledger; }

    public IndexBackend backend() { return backend; }

    public int port() { return config.port; }
}