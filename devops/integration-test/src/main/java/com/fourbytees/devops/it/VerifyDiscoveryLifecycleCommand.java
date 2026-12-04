package com.fourbytees.devops.it;

import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure-Java replacement for {@code scripts/verify_discovery_lifecycle.py}.
 * Monitors Consul passing {@code search-worker} instances and Nginx gateway routing,
 * optionally toggling a worker's search role in place to measure deregistration and recovery propagation times.
 */
public final class VerifyDiscoveryLifecycleCommand {
    private VerifyDiscoveryLifecycleCommand() {}

    @SuppressWarnings("unchecked")
    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-integration-test.jar verify-discovery --consul-url <url> --gateway-url <url> [options]");
            System.out.println("Options:");
            System.out.println("  --consul-url <url>         Consul HTTP API URL (e.g. http://192.168.1.101:8500)");
            System.out.println("  --gateway-url <url>        Public Nginx gateway URL (e.g. http://192.168.1.101:7000)");
            System.out.println("  --duration-seconds <int>   Monitoring duration in seconds (default: 60)");
            System.out.println("  --interval-seconds <sec>   Sampling interval in seconds (default: 1.0)");
            System.out.println("  --query <term>             Search query probed through gateway (default: commonterm)");
            System.out.println("  --toggle-worker <url>      Optional worker URL whose search role is removed and restored");
            System.out.println("  --run-id <id>              Run identifier (default: UTC timestamp)");
            System.out.println("  --runs-dir <path>          Output root directory (default: results/runs)");
            return 0;
        }
        String consulUrl = DevopsHttp.stripTrailingSlash(parser.require("consul-url"));
        String gatewayUrl = DevopsHttp.stripTrailingSlash(parser.require("gateway-url"));
        int durationSeconds = parser.getInt("duration-seconds", 60);
        long intervalMs = Math.max(200L, Math.round(parser.getDouble("interval-seconds", 1.0) * 1000.0));
        String query = parser.get("query", "commonterm");
        String toggleWorker = parser.has("toggle-worker") ? DevopsHttp.stripTrailingSlash(parser.require("toggle-worker")) : null;
        String runId = parser.get("run-id", RunArtifacts.newRunId());
        Path runsRoot = Path.of(parser.get("runs-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));
        Path outDir = RunArtifacts.runDir(runsRoot, runId);

        DevopsHttp http = new DevopsHttp();
        List<Map<String, Object>> observations = new ArrayList<>();
        List<Map<String, Object>> events = new ArrayList<>();

        List<String> originalRoles = null;
        String toggledWorkerId = null;
        if (toggleWorker != null) {
            DevopsHttp.Response who = http.get(toggleWorker + "/whoami", Duration.ofSeconds(5));
            if (who.bodyAsMap() != null && who.bodyAsMap().get("workerId") != null) {
                toggledWorkerId = String.valueOf(who.bodyAsMap().get("workerId"));
            } else if (!who.header("X-Worker-Id").isBlank()) {
                toggledWorkerId = who.header("X-Worker-Id");
            }
        }
        boolean toggledOff = false;
        boolean restored = false;

        long startNanos = System.nanoTime();
        long endNanos = startNanos + Duration.ofSeconds(durationSeconds).toNanos();
        long toggleOffNanos = startNanos + Duration.ofSeconds(Math.max(3, durationSeconds / 4)).toNanos();
        long toggleOnNanos = startNanos + Duration.ofSeconds(Math.max(6, (durationSeconds * 2) / 3)).toNanos();

        try {
            while (System.nanoTime() < endNanos) {
                long now = System.nanoTime();
                if (toggleWorker != null && !toggledOff && now >= toggleOffNanos) {
                    DevopsHttp.Response cur = http.get(toggleWorker + "/internal/roles", Duration.ofSeconds(5));
                    if (cur.bodyAsMap() != null && cur.bodyAsMap().get("active") instanceof List<?> l) {
                        originalRoles = l.stream().map(String::valueOf).toList();
                    } else {
                        originalRoles = List.of("search");
                    }
                    List<String> withoutSearch = originalRoles.stream().filter(r -> !"search".equals(r)).toList();
                    http.post(toggleWorker + "/internal/roles", Map.of("roles", withoutSearch), Duration.ofSeconds(5));
                    Map<String, Object> ev = new LinkedHashMap<>();
                    ev.put("timestamp", RunArtifacts.utcNow());
                    ev.put("epoch_ms", System.currentTimeMillis());
                    ev.put("event", "removed_search_role");
                    ev.put("worker", toggleWorker);
                    ev.put("worker_id", toggledWorkerId == null ? "" : toggledWorkerId);
                    events.add(ev);
                    toggledOff = true;
                }
                if (toggleWorker != null && toggledOff && !restored && now >= toggleOnNanos) {
                    http.post(toggleWorker + "/internal/roles", Map.of("roles", originalRoles), Duration.ofSeconds(5));
                    Map<String, Object> ev = new LinkedHashMap<>();
                    ev.put("timestamp", RunArtifacts.utcNow());
                    ev.put("epoch_ms", System.currentTimeMillis());
                    ev.put("event", "restored_search_role");
                    ev.put("worker", toggleWorker);
                    ev.put("worker_id", toggledWorkerId == null ? "" : toggledWorkerId);
                    events.add(ev);
                    restored = true;
                }

                List<String> passingIds = fetchConsulPassingIds(http, consulUrl);
                DevopsHttp.Response gwResp = http.get(
                        gatewayUrl + "/search?q=" + DevopsHttp.encodeParam(query), Duration.ofSeconds(5));

                Map<String, Object> obs = new LinkedHashMap<>();
                obs.put("timestamp", RunArtifacts.utcNow());
                obs.put("epoch_ms", System.currentTimeMillis());
                obs.put("passing_count", passingIds.size());
                obs.put("passing_service_ids", String.join(";", passingIds));
                obs.put("gateway_http_status", gwResp.status());
                obs.put("gateway_worker_id", gwResp.header("X-Worker-Id"));
                obs.put("gateway_latency_ms", Math.round(gwResp.latencyMs() * 1000.0) / 1000.0);
                obs.put("error", gwResp.error());
                observations.add(obs);

                Thread.sleep(intervalMs);
            }
        } finally {
            if (toggleWorker != null && toggledOff && !restored && originalRoles != null) {
                http.post(toggleWorker + "/internal/roles", Map.of("roles", originalRoles), Duration.ofSeconds(5));
            }
        }

        Map<String, Object> propagation = computePropagationSummary(toggledWorkerId, events, observations);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("run_id", runId);
        root.put("consul_url", consulUrl);
        root.put("gateway_url", gatewayUrl);
        root.put("toggled_worker_id", toggledWorkerId == null ? "" : toggledWorkerId);
        root.put("events", events);
        root.put("propagation_summary", propagation);
        root.put("observations", observations);

        RunArtifacts.writeJson(outDir.resolve("discovery-lifecycle.json"), root);
        RunArtifacts.writeCsv(outDir.resolve("discovery-lifecycle.csv"), List.of(
                "timestamp", "epoch_ms", "passing_count", "passing_service_ids", "gateway_http_status",
                "gateway_worker_id", "gateway_latency_ms", "error"), observations);
        StringBuilder md = new StringBuilder();
        md.append("# Discovery lifecycle run — ").append(runId).append("\n\n");
        md.append("- Observations recorded: ").append(observations.size()).append("\n");
        md.append("- Toggle events: ").append(events.size()).append("\n");
        md.append("- Toggled worker ID: `").append(toggledWorkerId == null ? "none" : toggledWorkerId).append("`\n");
        md.append("- Consul deregistration propagation (ms): ").append(propagation.get("consul_deregistration_ms")).append("\n");
        md.append("- Consul reregistration propagation (ms): ").append(propagation.get("consul_reregistration_ms")).append("\n");
        md.append("- Gateway last routed to removed worker after toggle (ms): ")
                .append(propagation.get("gateway_last_routed_to_removed_worker_after_ms")).append("\n");
        md.append("- Gateway 5xx/timeout responses observed: ").append(propagation.get("gateway_5xx_count")).append("\n");
        Files.writeString(outDir.resolve("discovery-lifecycle.md"), md.toString(), StandardCharsets.UTF_8);

        System.out.println(outDir.toAbsolutePath());
        return 0;
    }

    static Map<String, Object> computePropagationSummary(String toggledWorkerId,
                                                         List<Map<String, Object>> events,
                                                         List<Map<String, Object>> observations) {
        Long removedAt = null;
        Long restoredAt = null;
        for (Map<String, Object> ev : events) {
            String type = String.valueOf(ev.get("event"));
            long ts = ev.get("epoch_ms") instanceof Number n ? n.longValue() : -1L;
            if ("removed_search_role".equals(type) && ts >= 0) removedAt = ts;
            if ("restored_search_role".equals(type) && ts >= 0) restoredAt = ts;
        }
        Long deregMs = null;
        Long reregMs = null;
        Long lastRoutedAfterRemoveMs = null;
        int routedToRemovedCount = 0;
        int gateway5xx = 0;

        for (Map<String, Object> obs : observations) {
            Object stObj = obs.get("gateway_http_status");
            if (!(stObj instanceof Number n) || n.intValue() >= 500) {
                gateway5xx++;
            }
            long ts = obs.get("epoch_ms") instanceof Number n ? n.longValue() : -1L;
            String idsRaw = String.valueOf(obs.getOrDefault("passing_service_ids", ""));
            List<String> passing = idsRaw.isBlank() ? List.of() : List.of(idsRaw.split(";"));
            String gwWorker = String.valueOf(obs.getOrDefault("gateway_worker_id", ""));

            if (toggledWorkerId != null && !toggledWorkerId.isBlank() && ts >= 0) {
                if (removedAt != null && ts >= removedAt && (restoredAt == null || ts < restoredAt)) {
                    if (deregMs == null && !passing.contains(toggledWorkerId)) {
                        deregMs = ts - removedAt;
                    }
                    if (toggledWorkerId.equals(gwWorker)) {
                        routedToRemovedCount++;
                        lastRoutedAfterRemoveMs = ts - removedAt;
                    }
                }
                if (restoredAt != null && ts >= restoredAt && reregMs == null && passing.contains(toggledWorkerId)) {
                    reregMs = ts - restoredAt;
                }
            }
        }

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("toggled_worker_id", toggledWorkerId == null ? "" : toggledWorkerId);
        summary.put("consul_deregistration_ms", deregMs);
        summary.put("consul_reregistration_ms", reregMs);
        summary.put("gateway_routed_to_removed_worker_after_toggle_count", routedToRemovedCount);
        summary.put("gateway_last_routed_to_removed_worker_after_ms", lastRoutedAfterRemoveMs);
        summary.put("gateway_5xx_count", gateway5xx);
        return summary;
    }

    @SuppressWarnings("unchecked")
    static List<String> fetchConsulPassingIds(DevopsHttp http, String consulUrl) {
        DevopsHttp.Response resp = http.get(consulUrl + "/v1/health/service/search-worker", Duration.ofSeconds(5));
        if (!resp.is2xx() || !(resp.jsonBody() instanceof List<?> entries)) {
            return List.of();
        }
        List<String> passing = new ArrayList<>();
        for (Object item : entries) {
            if (!(item instanceof Map<?, ?> map)) continue;
            Map<String, Object> service = map.get("Service") instanceof Map<?, ?> sm ? (Map<String, Object>) sm : Map.of();
            List<?> checks = map.get("Checks") instanceof List<?> cl ? cl : List.of();
            boolean allPassing = !checks.isEmpty() && checks.stream().allMatch(c ->
                    c instanceof Map<?, ?> cm && "passing".equals(cm.get("Status")));
            if (allPassing && service.get("ID") != null) {
                passing.add(String.valueOf(service.get("ID")));
            }
        }
        return passing;
    }
}
