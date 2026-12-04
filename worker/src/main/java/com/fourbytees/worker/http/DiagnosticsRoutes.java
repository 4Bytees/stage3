package com.fourbytees.worker.http;

import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.model.LedgerEntry;
import com.fourbytees.common.node.TaskLedger;
import com.fourbytees.common.spi.ClusterDiagnosticsSupport;
import com.fourbytees.common.spi.ClusterInfo;
import com.fourbytees.common.spi.Coordination;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.ingestion.queue.CrawlTaskQueue;
import com.fourbytees.worker.role.RoleManager;
import io.javalin.Javalin;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Cluster, partition diagnostics, and task-ledger inspection routes.
 */
final class DiagnosticsRoutes {
    private static final Logger log = LoggerFactory.getLogger(DiagnosticsRoutes.class);

    private final Coordination coordination;
    private final RoleManager roles;
    private final TaskLedger ledger;
    private final CrawlTaskQueue queue;
    private final IndexBackend backend;
    private final ClusterDiagnosticsSupport clusterDiagnostics;
    private final WorkerHttpSupport http;

    DiagnosticsRoutes(Coordination coordination, RoleManager roles, TaskLedger ledger, CrawlTaskQueue queue,
                      IndexBackend backend, ClusterDiagnosticsSupport clusterDiagnostics, WorkerHttpSupport http) {
        this.coordination = coordination;
        this.roles = roles;
        this.ledger = ledger;
        this.queue = queue;
        this.backend = backend;
        this.clusterDiagnostics = clusterDiagnostics;
        this.http = http;
    }

    void register(Javalin app) {
        app.get("/internal/index/partitions", this::indexPartitions);
        app.get("/internal/index/diagnostics", this::indexPartitions);
        app.get("/internal/diagnostics/cluster", this::clusterDiagnostics);
        app.get("/internal/cluster", ctx -> http.json(ctx, 200, clusterSummary()));
        app.get("/internal/ledger", this::ledgerList);
        app.get("/internal/ledger/matrix", this::ledgerMatrix);
    }

    Map<String, Object> clusterSummary() {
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
        if (clusterDiagnostics != null) {
            body.put("indexBackupCount", clusterDiagnostics.backupCount());
            body.put("indexPartitionsByMember", clusterDiagnostics.primaryPartitionsByMember());
        }
        return body;
    }

    private void indexPartitions(Context ctx) {
        if (clusterDiagnostics == null) {
            http.json(ctx, 404, Map.of(
                    "error", "Distributed partition diagnostics are not supported by active index backend",
                    "indexBackend", backend.name()));
            return;
        }
        http.json(ctx, 200, clusterDiagnostics.snapshot());
    }

    private void clusterDiagnostics(Context ctx) {
        try {
            Map<String, Object> topology = new LinkedHashMap<>();
            topology.put("indexBackend", backend.name());
            if (clusterDiagnostics != null) {
                topology.putAll(clusterDiagnostics.clusterTopologySnapshot());
            } else {
                ClusterInfo info = coordination.clusterInfo();
                List<Map<String, Object>> members = new ArrayList<>();
                for (ClusterInfo.Member member : info.members()) {
                    Map<String, Object> details = new LinkedHashMap<>();
                    details.put("uuid", member.nodeId());
                    details.put("address", member.address());
                    details.put("local", member.local());
                    details.put("partition_count", 0);
                    details.put("backup_count", 0);
                    members.add(details);
                }
                topology.put("members", members);
                topology.put("partition_count", 0);
                topology.put("backup_count", 0);
                topology.put("configured_backup_count", 0);
                topology.put("cp_member_count", 0);
                topology.put("configured_cp_member_count", 0);
            }
            topology.put("clusterName", coordination.clusterInfo().clusterName());
            topology.put("worker_id", http.workerId());
            topology.put("node_host", http.nodeHost());
            topology.put("roles", roles.activeRoles());
            topology.put("role_status", roles.statuses());
            topology.put("crawl_queue", queue.stats());
            http.json(ctx, 200, topology);
        } catch (RuntimeException e) {
            log.error("Cluster diagnostics failed", e);
            http.json(ctx, 503, ApiErrors.serviceUnavailable("Cluster diagnostics are currently unavailable."));
        }
    }

    private void ledgerList(Context ctx) {
        int limit = 100;
        String raw = ctx.queryParam("limit");
        if (raw != null && !raw.isBlank()) {
            try {
                limit = Math.max(1, Math.min(10_000, Integer.parseInt(raw.trim())));
            } catch (NumberFormatException e) {
                http.json(ctx, 400, ApiErrors.badRequest("Parameter 'limit' must be an integer."));
                return;
            }
        }
        List<LedgerEntry> entries = ledger.entries(ctx.queryParam("type"), ctx.queryParam("node"), limit);
        http.json(ctx, 200, Map.of("count", entries.size(), "entries", entries));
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
        http.json(ctx, 200, body);
    }
}
