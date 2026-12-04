package com.fourbytees.devops.monitor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Structured polling monitor inspecting worker readiness, active roles, and cluster diagnostics.
 */
public final class ClusterWatchCommand {
    private ClusterWatchCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of("once"));
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-monitor.jar cluster-watch --workers <url1,url2,...> [options]");
            System.out.println("Options:");
            System.out.println("  --workers <u1,u2,...>   Comma-separated worker base URLs");
            System.out.println("  --once                  Run a single polling iteration");
            System.out.println("  --iterations <int>      Number of polling iterations (default: 1)");
            System.out.println("  --interval-ms <long>    Delay between iterations in ms (default: 2000)");
            return 0;
        }
        List<String> workers = parser.getCsvList("workers", "");
        if (workers.isEmpty()) {
            workers = parser.positionals();
        }
        if (workers.isEmpty()) {
            throw new IllegalArgumentException("Usage: cluster-watch --workers http://host1:7001,http://host2:7002 [--iterations 1] [--interval-ms 2000]");
        }
        int iterations = parser.flag("once") ? 1 : parser.getInt("iterations", 1);
        long intervalMs = parser.getLong("interval-ms", 2000L);
        DevopsHttp http = new DevopsHttp();

        for (int i = 0; i < iterations; i++) {
            List<Map<String, Object>> snapshots = new ArrayList<>();
            for (String rawUrl : workers) {
                String base = DevopsHttp.stripTrailingSlash(rawUrl);
                DevopsHttp.Response ready = http.get(base + "/ready", Duration.ofSeconds(4));
                DevopsHttp.Response whoami = http.get(base + "/whoami", Duration.ofSeconds(4));
                DevopsHttp.Response diag = http.get(base + "/internal/diagnostics/cluster", Duration.ofSeconds(4));

                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("timestamp", RunArtifacts.utcNow());
                entry.put("url", base);
                entry.put("ready_http", ready.status());
                entry.put("worker_id", ready.header("X-Worker-Id"));
                entry.put("node_host", ready.header("X-Node-Host"));
                if (whoami.bodyAsMap() != null) {
                    entry.put("roles", whoami.bodyAsMap().get("roles"));
                    entry.put("indexBackend", whoami.bodyAsMap().get("indexBackend"));
                    entry.put("indexVersion", whoami.bodyAsMap().get("indexVersion"));
                }
                if (diag.bodyAsMap() != null) {
                    entry.put("partition_count", diag.bodyAsMap().get("partition_count"));
                    entry.put("backup_count", diag.bodyAsMap().get("backup_count"));
                }
                snapshots.add(entry);
            }
            System.out.println(RunArtifacts.gson().toJson(snapshots));
            if (i + 1 < iterations) {
                Thread.sleep(intervalMs);
            }
        }
        return 0;
    }
}
