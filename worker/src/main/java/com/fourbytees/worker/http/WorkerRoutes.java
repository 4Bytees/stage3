package com.fourbytees.worker.http;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.common.node.TaskIds;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.spi.ClusterInfo;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.DocumentStore;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.index.hazelcast.HazelcastIndexDiagnostics;
import com.fourbytees.index.sqlite.SnapshotStore;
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
import com.google.gson.Gson;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

public class WorkerRoutes {
    private static final Logger log = LoggerFactory.getLogger(WorkerRoutes.class);
    private static final String ATTR_START = "t0";
    private static final String HEADER_REQUEST_ID = "X-Request-Id";
    private static final String HEADER_NODE_ID = "X-Node-Id";

    private final WorkerConfig config;
    private final NodeIdentity identity;
    private final Coordination coordination;
    private final RoleManager roles;
    private final TaskLedger ledger;
    private final CrawlTaskQueue queue;
    private final DocumentStore documents;
    private final OutboxService outbox;
    private final IndexingOrchestrator orchestrator;
    private final IndexRebuilder rebuilder;
    private final IndexBackend backend;
    private final SearchRole searchRole;
    private final JmsSupplier jms;
    private final SnapshotStore snapshotStore;
    private final HazelcastIndexDiagnostics hzDiagnostics;
    private final AtomicLong lastFreshnessMs;
    private final String workerId;
    private final String nodeHost;
    private final Gson gson = new Gson();

    public WorkerRoutes(WorkerConfig config, NodeIdentity identity, Coordination coordination, RoleManager roles,
                        TaskLedger ledger, CrawlTaskQueue queue, DocumentStore documents, OutboxService outbox,
                        IndexingOrchestrator orchestrator, IndexRebuilder rebuilder, IndexBackend backend,
                        SearchRole searchRole, JmsSupplier jms, SnapshotStore snapshotStore,
                        AtomicLong lastFreshnessMs) {
        this.config = config;
        this.identity = identity;
        this.coordination = coordination;
        this.roles = roles;
        this.ledger = ledger;
        this.queue = queue;
        this.documents = documents;
        this.outbox = outbox;
        this.orchestrator = orchestrator;
        this.rebuilder = rebuilder;
        this.backend = backend;
        this.searchRole = searchRole;
        this.jms = jms;
        this.snapshotStore = snapshotStore;
        this.hzDiagnostics = backend.extension(HazelcastIndexDiagnostics.class)
                .map(HazelcastIndexDiagnostics.class::cast)
                .orElse(null);
        this.lastFreshnessMs = lastFreshnessMs != null ? lastFreshnessMs : new AtomicLong(-1L);
        this.workerId = config.workerId.isBlank() ? identity.nodeId() : config.workerId;
        this.nodeHost = config.nodeHost.isBlank()
                ? (identity.address() == null || identity.address().isBlank() ? identity.hostname() : identity.address())
                : config.nodeHost;
    }

    public void register(Javalin app) {
        app.before(this::beforeRequest);
        app.after(this::afterRequest);
        app.exception(StorageException.class, (e, ctx) -> {
            log.error("Storage failure while handling {} {}", ctx.method(), ctx.path(), e);
            json(ctx, 503, ApiErrors.storageUnavailable());
        });
        app.exception(Exception.class, (e, ctx) -> {
            log.error("Unhandled failure while handling {} {}", ctx.method(), ctx.path(), e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        });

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
        app.get("/internal/index/partitions", this::indexPartitions);
        app.get("/internal/index/diagnostics", this::indexPartitions);
        app.get("/internal/diagnostics/cluster", this::clusterDiagnostics);
        app.get("/internal/snapshot/{version}", this::downloadSnapshot);

        app.get("/health", this::health);
        app.get("/ready", this::ready);
        app.get("/whoami", this::whoami);
        app.get("/status", this::status);
        app.get("/internal/roles", this::getRoles);
        app.post("/internal/roles", this::setRoles);
        app.put("/internal/roles", this::setRoles);
        app.get("/internal/cluster", ctx -> json(ctx, 200, cluster()));
        app.get("/internal/ledger", this::ledgerList);
        app.get("/internal/ledger/matrix", this::ledgerMatrix);
    }

    private long snapshotVersion() {
        try {
            String raw = coordination.<String, String>map(SystemConstants.MAP_INDEX_META)
                    .get(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY);
            if (raw == null) return 0L;
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return 0L;
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private void downloadSnapshot(Context ctx) {
        if (snapshotStore == null) {
            json(ctx, 404, Map.of("error", "Snapshots not supported by active index backend"));
            return;
        }
        long version;
        try {
            version = Long.parseLong(ctx.pathParam("version"));
        } catch (NumberFormatException e) {
            json(ctx, 400, Map.of("error", "Invalid snapshot version"));
            return;
        }
        Optional<Path> snap = snapshotStore.findSnapshot(version);
        if (snap.isEmpty()) {
            json(ctx, 404, Map.of("error", "Snapshot not found for version " + version));
            return;
        }
        Path file = snap.get();
        try {
            ctx.status(200)
                    .contentType("application/octet-stream")
                    .header("Content-Length", String.valueOf(Files.size(file)))
                    .header("Content-Disposition", "attachment; filename=\"" + file.getFileName() + "\"")
                    .result(Files.newInputStream(file)); // Javalin closes the stream after sending it
        } catch (IOException e) {
            log.error("Failed to stream snapshot v{} from {}", version, file, e);
            json(ctx, 500, ApiErrors.internalServerError());
        }
    }

    private void beforeRequest(Context ctx) {
        String requestId = ctx.header(HEADER_REQUEST_ID);
        if (requestId == null || requestId.isBlank() || requestId.length() > 80) {
            requestId = TaskIds.newRequestId();
        }
        MDC.put("requestId", requestId);
        MDC.put("worker_id", workerId);
        MDC.put("node_host", nodeHost);
        ctx.attribute(ATTR_START, System.nanoTime());
        ctx.header(HEADER_REQUEST_ID, requestId);
        ctx.header(HEADER_NODE_ID, identity.nodeId());
    }

    private void afterRequest(Context ctx) {
        try {
            ctx.header("X-Worker-Id", workerId);
            ctx.header("X-Node-Host", nodeHost);
            if (isSearchOrIndexOperation(ctx.path())) {
                ctx.header("X-Served-Version", String.valueOf(safeServedVersion()));
            }
            Long t0 = ctx.attribute(ATTR_START);
            long ms = t0 == null ? -1 : (System.nanoTime() - t0) / 1_000_000;
            String path = ctx.path();
            if (!path.equals("/health") && !path.equals("/ready")) {
                log.info("HTTP {} {} -> {} in {}ms", ctx.method(), path, ctx.statusCode(), ms);
            }
            boolean traced = path.equals("/search") && (config.traceSearch || "1".equals(ctx.header("X-Trace")));
            if (traced) {
                String requestId = MDC.get("requestId");
                try (TaskLedger.Scope scope = ledger.begin(SystemConstants.TASK_SEARCH, 0, "search-" + requestId)) {
                    scope.detail("q=" + ctx.queryParam("q") + " status=" + ctx.statusCode() + " ms=" + ms);
                }
            }
        } finally {
            MDC.remove("requestId");
            MDC.remove("worker_id");
            MDC.remove("node_host");
        }
    }

    private static boolean isSearchOrIndexOperation(String path) {
        return path.equals("/search") || path.equals("/search/filters") || path.startsWith("/books/")
                || path.startsWith("/internal/index/");
    }

    private long safeServedVersion() {
        try {
            return backend.reader().servedVersion();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    private void health(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "worker");
        body.put("status", "running");
        body.put("nodeId", identity.nodeId());
        body.put("workerId", workerId);
        body.put("nodeHost", nodeHost);
        json(ctx, 200, body);
    }

    private void indexPartitions(Context ctx) {
        if (hzDiagnostics == null) {
            json(ctx, 404, Map.of("error", "Distributed partition diagnostics are not supported by active index backend",
                    "indexBackend", backend.name()));
            return;
        }
        json(ctx, 200, hzDiagnostics.snapshot());
    }

    private void clusterDiagnostics(Context ctx) {
        if (hzDiagnostics == null) {
            json(ctx, 404, Map.of("error", "Cluster diagnostics are not supported by active index backend",
                    "indexBackend", backend.name()));
            return;
        }
        try {
            Map<String, Object> topology = new LinkedHashMap<>(hzDiagnostics.clusterTopologySnapshot());
            topology.put("clusterName", coordination.clusterInfo().clusterName());
            topology.put("worker_id", workerId);
            topology.put("node_host", nodeHost);
            topology.put("roles", roles.activeRoles());
            topology.put("role_status", roles.statuses());
            topology.put("crawl_queue", queue.stats());
            json(ctx, 200, topology);
        } catch (RuntimeException e) {
            log.error("Cluster diagnostics failed", e);
            json(ctx, 503, ApiErrors.serviceUnavailable("Cluster diagnostics are currently unavailable."));
        }
    }

    private void ready(Context ctx) {
        Map<String, Object> checks = new LinkedHashMap<>();
        boolean ready = true;
        List<String> reasons = new ArrayList<>();

        boolean searchActive = roles.isActive(SystemConstants.ROLE_SEARCH);
        checks.put("searchRoleActive", searchActive);
        if (!searchActive) {
            ready = false;
            reasons.add("search role is not active");
        } else {
            boolean healthy;
            try {
                healthy = backend.reader().isHealthy();
            } catch (RuntimeException e) {
                healthy = false;
                reasons.add("index backend health check failed: " + e.getMessage());
            }
            checks.put("indexBackendHealthy", healthy);
            if (!healthy) {
                ready = false;
                reasons.add("index backend is not healthy");
            }
            long served;
            try {
                served = backend.reader().servedVersion();
            } catch (RuntimeException e) {
                served = -1L;
                ready = false;
                reasons.add("failed to read served index version");
            }
            long counter = safeIndexCounter();
            // Design A: a node is current when it holds the latest PUBLISHED SNAPSHOT (file already available);
            // the raw counter also moves with every book indexed on any index node and is shown for reference.
            long published = snapshotStore != null ? snapshotVersion() : counter;
            checks.put("servedIndexVersion", served);
            checks.put("publishedIndexVersion", published);
            checks.put("indexCounter", counter);
            long lag = published >= 0 && served >= 0 ? Math.max(0L, published - served) : Long.MAX_VALUE;
            checks.put("indexVersionTolerance", config.readyVersionTolerance);
            if (served < 0 || published < 0 || lag > config.readyVersionTolerance) {
                ready = false;
                reasons.add("served index version " + served + " is behind published version " + published
                        + " by " + lag + " (allowed tolerance " + config.readyVersionTolerance + ")");
            }
        }
        if (hzDiagnostics != null) {
            HazelcastIndexDiagnostics.ReadinessReport pr = hzDiagnostics.checkReadiness();
            checks.put("hazelcastRunning", pr.hazelcastRunning());
            checks.put("partitionTableInitialized", pr.partitionTableInitialized());
            checks.put("localMemberSafe", pr.localMemberSafe());
            checks.put("clusterSafe", pr.clusterSafe());
            checks.put("localPartitions", pr.localPartitions());
            checks.put("totalPartitions", pr.totalPartitions());
            checks.put("partitionLostCount", pr.partitionLostCount());
            if (!pr.ready()) {
                ready = false;
                for (String reason : pr.reasons()) {
                    if (!reasons.contains(reason)) {
                        reasons.add(reason);
                    }
                }
            }
        }
        try {
            int clusterSize = coordination.clusterInfo().size();
            checks.put("clusterSize", clusterSize);
            checks.put("coordinationHealthy", clusterSize > 0);
            if (clusterSize <= 0) {
                ready = false;
                reasons.add("cluster coordination has no connected members");
            }
        } catch (RuntimeException e) {
            checks.put("clusterSize", 0);
            checks.put("coordinationHealthy", false);
            ready = false;
            reasons.add("cluster coordination unavailable");
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ready", ready);
        body.put("nodeId", identity.nodeId());
        body.put("workerId", workerId);
        body.put("nodeHost", nodeHost);
        body.put("roles", roles.activeRoles());
        body.put("checks", checks);
        if (!ready) body.put("reasons", reasons);
        json(ctx, ready ? 200 : 503, body);
    }

    private long safeIndexCounter() {
        try {
            return coordination.indexVersion().current();
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private void whoami(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", identity.nodeId());
        body.put("workerId", workerId);
        body.put("nodeHost", nodeHost);
        body.put("hostname", identity.hostname());
        body.put("address", identity.address());
        body.put("pid", identity.pid());
        body.put("port", config.port);
        body.put("startedAt", identity.startedAt().toString());
        body.put("uptimeSeconds", identity.uptimeSeconds());
        body.put("java", NodeIdentity.javaRuntime());
        body.put("roles", roles.activeRoles());
        body.put("configuredRoles", config.initialRoles);
        body.put("indexBackend", backend.name());
        body.put("documentStore", documents.describe());
        body.put("indexVersion", coordination.indexVersion().current());
        body.put("tasksExecutedHere", ledger.executedHereByType());
        body.put("crawlQueue", queue.stats());
        body.put("cluster", cluster());
        json(ctx, 200, body);
    }

    private void status(Context ctx) {
        boolean healthy;
        try {
            healthy = backend.reader().isHealthy();
        } catch (RuntimeException e) {
            healthy = false;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("service", "worker");
        body.put("status", healthy ? "running" : "degraded");
        body.put("nodeId", identity.nodeId());
        body.put("index_status", healthy ? "connected" : "error");
        body.put("active_index_version", safeIndexCounter());
        body.put("served_index_version", safeServedVersion());
        body.put("last_freshness_ms", lastFreshnessMs.get());
        body.put("roles", roles.statuses());
        json(ctx, 200, body);
    }

    private Map<String, Object> cluster() {
        ClusterInfo info = coordination.clusterInfo();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("clusterName", info.clusterName());
        body.put("size", info.size());
        body.put("localMemberId", info.localMemberId());
        List<Map<String, Object>> members = new ArrayList<>();
        for (ClusterInfo.Member member : info.members()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("nodeId", member.nodeId());
            m.put("address", member.address());
            m.put("local", member.local());
            members.add(m);
        }
        body.put("members", members);
        if (hzDiagnostics != null) {
            body.put("indexBackupCount", hzDiagnostics.backupCount());
            body.put("indexPartitionsByMember", hzDiagnostics.primaryPartitionsByMember());
        }
        return body;
    }

    private void getRoles(Context ctx) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("nodeId", identity.nodeId());
        body.put("active", roles.activeRoles());
        body.put("status", roles.statuses());
        body.put("assignments", coordination.<String, String>map(SystemConstants.MAP_ROLE_ASSIGNMENTS).entries());
        json(ctx, 200, body);
    }

    @SuppressWarnings("unchecked")
    private void setRoles(Context ctx) {
        String rolesParam = ctx.queryParam("roles");
        String target = ctx.queryParam("node");
        Set<String> wanted = null;
        if (rolesParam != null) {
            wanted = RoleManager.parse(rolesParam);
        } else if (ctx.body() != null && !ctx.body().isBlank()) {
            try {
                Map<String, Object> parsed = gson.fromJson(ctx.body(), Map.class);
                Object list = parsed == null ? null : parsed.get("roles");
                if (list instanceof List<?> items) {
                    wanted = new TreeSet<>();
                    for (Object item : items) wanted.add(String.valueOf(item).trim().toLowerCase());
                }
                if (target == null && parsed != null && parsed.get("node") != null) {
                    target = String.valueOf(parsed.get("node"));
                }
            } catch (RuntimeException e) {
                json(ctx, 400, Map.of("error", "Bad Request", "message", "Body must be JSON like {\"roles\":[\"crawl\"]}."));
                return;
            }
        }
        if (wanted == null) {
            json(ctx, 400, Map.of("error", "Bad Request",
                    "message", "Pass ?roles=crawl,index,search or a JSON body {\"roles\":[...]}."));
            return;
        }
        try {
            if (target == null || target.isBlank() || target.equals(identity.nodeId())) {
                Set<String> active = roles.setRoles(wanted);
                json(ctx, 200, Map.of("nodeId", identity.nodeId(), "active", active));
            } else {
                roles.assignTo(target, wanted);
                json(ctx, 202, Map.of("node", target, "requested", wanted,
                        "message", "Assignment written; the target node applies it when it sees the change."));
            }
        } catch (IllegalArgumentException e) {
            json(ctx, 400, Map.of("error", "Bad Request", "message", e.getMessage()));
        }
    }

    private void ledgerList(Context ctx) {
        int limit = 100;
        String raw = ctx.queryParam("limit");
        if (raw != null && !raw.isBlank()) {
            try {
                limit = Math.max(1, Math.min(10_000, Integer.parseInt(raw.trim())));
            } catch (NumberFormatException e) {
                json(ctx, 400, Map.of("error", "Bad Request", "message", "Parameter 'limit' must be an integer."));
                return;
            }
        }
        List<LedgerEntry> entries = ledger.entries(ctx.queryParam("type"), ctx.queryParam("node"), limit);
        json(ctx, 200, Map.of("count", entries.size(), "entries", entries));
    }

    private void ledgerMatrix(Context ctx) {
        Map<String, Map<String, Integer>> matrix = new TreeMap<>();
        Set<String> types = new TreeSet<>();
        int total = 0;
        for (LedgerEntry entry : ledger.entries(null, null, 0)) {
            matrix.computeIfAbsent(entry.nodeId(), k -> new TreeMap<>()).merge(entry.type(), 1, Integer::sum);
            types.add(entry.type());
            total++;
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("types", types);
        body.put("nodes", matrix.keySet());
        body.put("matrix", matrix);
        body.put("total", total);
        json(ctx, 200, body);
    }
}
