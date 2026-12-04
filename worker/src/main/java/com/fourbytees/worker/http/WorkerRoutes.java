package com.fourbytees.worker.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.ClusterDiagnosticsSupport;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.SnapshotSupport;
import com.fourbytees.indexing.http.IndexHandlers;
import com.fourbytees.indexing.service.IndexRebuilder;
import com.fourbytees.indexing.service.IndexingOrchestrator;
import com.fourbytees.ingestion.http.IngestionHandlers;
import com.fourbytees.ingestion.outbox.OutboxService;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.search.http.SearchHandlers;
import com.fourbytees.search.role.SearchRole;
import com.fourbytees.worker.config.WorkerConfig;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Top-level HTTP route registrar composing middleware, domain handlers, and focused internal routers.
 */
public class WorkerRoutes {
    private final WorkerHttpSupport http;
    private final RoleManager roles;
    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final OutboxService outbox;
    private final IndexingOrchestrator orchestrator;
    private final IndexRebuilder rebuilder;
    private final IndexBackend backend;
    private final SearchRole searchRole;
    private final HealthAndIdentityRoutes healthAndIdentityRoutes;
    private final RoleManagementRoutes roleManagementRoutes;
    private final DiagnosticsRoutes diagnosticsRoutes;
    private final SnapshotRoutes snapshotRoutes;

    public WorkerRoutes(WorkerConfig config, NodeIdentity identity, Coordination coordination, RoleManager roles,
                        TaskLedger ledger, CrawlTaskQueue queue, DocumentStore documents, OutboxService outbox,
                        IndexingOrchestrator orchestrator, IndexRebuilder rebuilder, IndexBackend backend,
                        SearchRole searchRole, JmsSupplier jms, SnapshotSupport snapshotSupport,
                        AtomicLong lastFreshnessMs) {
        this.roles = roles;
        this.queue = queue;
        this.documents = documents;
        this.outbox = outbox;
        this.orchestrator = orchestrator;
        this.rebuilder = rebuilder;
        this.backend = backend;
        this.searchRole = searchRole;
        ClusterDiagnosticsSupport clusterDiagnostics = backend.extension(ClusterDiagnosticsSupport.class)
                .map(ClusterDiagnosticsSupport.class::cast)
                .orElse(null);
        AtomicLong freshness = lastFreshnessMs != null ? lastFreshnessMs : new AtomicLong(-1L);

        this.http = new WorkerHttpSupport(config, identity, coordination, ledger, backend);
        this.diagnosticsRoutes = new DiagnosticsRoutes(
                coordination, roles, ledger, queue, backend, clusterDiagnostics, http);
        this.healthAndIdentityRoutes = new HealthAndIdentityRoutes(
                config, identity, coordination, roles, ledger, queue, documents, backend,
                snapshotSupport, clusterDiagnostics, freshness, diagnosticsRoutes::clusterSummary, http);
        this.roleManagementRoutes = new RoleManagementRoutes(identity, coordination, roles, http);
        this.snapshotRoutes = new SnapshotRoutes(snapshotSupport, http);
    }

    public void register(Javalin app) {
        http.registerMiddleware(app);

        IngestionHandlers ingest = new IngestionHandlers(queue, documents, outbox,
                () -> roles.isActive(SystemConstants.ROLE_CRAWL));
        app.post("/ingest/{id}", ingest::ingest);
        app.get("/ingest/status/{id}", ingest::status);
        app.get("/ingest/list", ingest::list);
        app.get("/ingest/tasks", ingest::tasks);

        SearchHandlers search = new SearchHandlers(backend::reader, () -> roles.isActive(SystemConstants.ROLE_SEARCH));
        app.get("/search", ctx -> {
            searchRole.countRequest();
            search.search(ctx);
        });
        app.get("/search/filters", search::filters);
        app.get("/books/{id}", search::bookById);

        IndexHandlers index = new IndexHandlers(orchestrator, backend::writer, rebuilder,
                () -> roles.isActive(SystemConstants.ROLE_INDEX));
        app.post("/internal/index/update/{id}", index::updateSingle);
        app.post("/internal/index/rebuild", index::rebuildAll);
        app.get("/internal/index/status", index::status);

        snapshotRoutes.register(app);
        healthAndIdentityRoutes.register(app);
        roleManagementRoutes.register(app);
        diagnosticsRoutes.register(app);
    }
}
