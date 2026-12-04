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
                    events.add(Map.of("timestamp", RunArtifacts.utcNow(), "event", "removed_search_role", "worker", toggleWorker));
                    toggledOff = true;
                }
                if (toggleWorker != null && toggledOff && !restored && now >= toggleOnNanos) {
                    http.post(toggleWorker + "/internal/roles", Map.of("roles", originalRoles), Duration.ofSeconds(5));
                    events.add(Map.of("timestamp", RunArtifacts.utcNow(), "event", "restored_search_role", "worker", toggleWorker));
                    restored = true;
                }

                List<String> passingIds = fetchConsulPassingIds(http, consulUrl);
                DevopsHttp.Response gwResp = http.get(
                        gatewayUrl + "/search?q=" + DevopsHttp.encodeParam(query), Duration.ofSeconds(5));

                Map<String, Object> obs = new LinkedHashMap<>();
                obs.put("timestamp", RunArtifacts.utcNow());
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

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("run_id", runId);
        root.put("consul_url", consulUrl);
        root.put("gateway_url", gatewayUrl);
        root.put("events", events);
        root.put("observations", observations);

        RunArtifacts.writeJson(outDir.resolve("discovery-lifecycle.json"), root);
        RunArtifacts.writeCsv(outDir.resolve("discovery-lifecycle.csv"), List.of(
                "timestamp", "passing_count", "passing_service_ids", "gateway_http_status",
                "gateway_worker_id", "gateway_latency_ms", "error"), observations);
        Files.writeString(outDir.resolve("discovery-lifecycle.md"),
                "# Discovery lifecycle run — " + runId + "\n\n"
                        + "- Observations recorded: " + observations.size() + "\n"
                        + "- Toggle events: " + events.size() + "\n",
                StandardCharsets.UTF_8);

        System.out.println(outDir.toAbsolutePath());
        return 0;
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
