package com.fourbytees.devops.it;

import com.fourbytees.devops.automation.SeedCommand;
import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.fourbytees.devops.monitor.TaskMatrixCommand;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure-Java end-to-end smoke test replacing {@code scripts/e2e_local.sh}.
 * Supports both homogeneous and split-role Design A / Design B clusters.
 */
public final class E2eSmokeCommand {
    private E2eSmokeCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-integration-test.jar e2e-smoke --nodes <url1,url2,...> [options]");
            System.out.println("Options:");
            System.out.println("  --nodes <u1,u2,...>          Comma-separated worker URLs (or positional args)");
            System.out.println("  --seed-file <path>           Book IDs seed file (default: seed/book_ids.txt)");
            System.out.println("  --gateway-url <url>          Optional public Nginx gateway URL for /search check");
            System.out.println("  --timeout-seconds <int>      Max seconds to wait for indexing (default: 300)");
            System.out.println("  --gateway-wait-seconds <int> Max seconds to retry gateway 502/503 convergence (default: 20)");
            return 0;
        }
        List<String> nodes = parser.getCsvList("nodes", "");
        if (nodes.isEmpty()) {
            nodes = parser.positionals();
        }
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("Usage: e2e-smoke --nodes http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 [--seed-file seed/book_ids.txt] [--gateway-url http://localhost:7000]");
        }
        Path seedFile = Path.of(parser.get("seed-file", "seed/book_ids.txt"));
        String gatewayUrl = parser.has("gateway-url") ? DevopsHttp.stripTrailingSlash(parser.require("gateway-url")) : null;
        int timeoutSeconds = parser.getInt("timeout-seconds", 300);
        int gatewayWaitSeconds = Math.max(1, parser.getInt("gateway-wait-seconds", 20));

        List<Integer> bookIds = SeedCommand.readBookIds(seedFile);
        int want = bookIds.size();
        DevopsHttp http = new DevopsHttp();

        List<String> allNodes = new ArrayList<>();
        List<String> crawlNodes = new ArrayList<>();
        List<String> indexNodes = new ArrayList<>();
        List<String> searchNodes = new ArrayList<>();
        String backendName = "";

        System.out.println("== whoami");
        for (String rawNode : nodes) {
            String n = DevopsHttp.stripTrailingSlash(rawNode);
            allNodes.add(n);
            DevopsHttp.Response resp = http.get(n + "/whoami", Duration.ofSeconds(10));
            if (!resp.is2xx() || resp.bodyAsMap() == null) {
                throw new IllegalStateException("Worker " + n + " /whoami failed: HTTP " + resp.status() + " " + resp.error());
            }
            Map<String, Object> info = resp.bodyAsMap();
            List<String> roles = info.get("roles") instanceof List<?> l ? l.stream().map(String::valueOf).toList() : List.of();
            String backend = String.valueOf(info.getOrDefault("indexBackend", ""));
            if (backendName.isEmpty()) backendName = backend;
            Object clusterObj = info.get("cluster");
            Object clusterSize = clusterObj instanceof Map<?, ?> cm ? cm.get("size") : "?";
            System.out.printf("  %s roles=%s backend=%s clusterSize=%s%n", info.get("nodeId"), roles, backend, clusterSize);
            if (roles.contains("crawl")) crawlNodes.add(n);
            if (roles.contains("index")) indexNodes.add(n);
            if (roles.contains("search")) searchNodes.add(n);
        }

        if (crawlNodes.isEmpty()) crawlNodes.add(allNodes.get(0));
        if (indexNodes.isEmpty()) indexNodes.add(allNodes.get(0));
        if (searchNodes.isEmpty()) searchNodes.add(allNodes.get(0));
        String primaryCrawl = crawlNodes.get(0);
        String primarySearch = searchNodes.get(0);

        LinkedHashSet<String> statusTargets = new LinkedHashSet<>();
        statusTargets.addAll(indexNodes);
        statusTargets.addAll(searchNodes);
        statusTargets.addAll(allNodes);
        List<String> indexStatusNodes = new ArrayList<>(statusTargets);

        System.out.printf("== seeding %d books across crawl nodes: %s%n", want, crawlNodes);
        SeedCommand.SeedReport seedReport = SeedCommand.seedFromFile(seedFile, crawlNodes, 3, Duration.ofSeconds(15));
        if (seedReport.failed() > 0) {
            throw new IllegalStateException("Seeding had " + seedReport.failed() + " hard failures");
        }

        System.out.printf("== waiting for downloads and indexing (max %d s)%n", timeoutSeconds);
        long deadline = System.nanoTime() + Duration.ofSeconds(timeoutSeconds).toNanos();
        int indexed = 0;
        while (System.nanoTime() < deadline) {
            DevopsHttp.Response downResp = http.get(primaryCrawl + "/ingest/list", Duration.ofSeconds(5));
            int down = downResp.bodyAsMap() != null && downResp.bodyAsMap().get("count") instanceof Number n ? n.intValue() : 0;
            indexed = maxIndexedBooks(http, indexStatusNodes);
            System.out.printf("  downloaded=%d indexed=%d / %d%n", down, indexed, want);
            if (indexed >= want) break;
            Thread.sleep(2_000L);
        }
        if (indexed < want) {
            throw new IllegalStateException("FAIL: only " + indexed + " / " + want + " books indexed within timeout");
        }

        System.out.println("== checking /ready on search nodes");
        for (String s : searchNodes) {
            boolean ready = false;
            long readyDeadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < readyDeadline) {
                DevopsHttp.Response r = http.get(s + "/ready", Duration.ofSeconds(5));
                if (Integer.valueOf(200).equals(r.status())) {
                    ready = true;
                    break;
                }
                Thread.sleep(1_000L);
            }
            if (!ready) {
                throw new IllegalStateException("FAIL: search node " + s + " never reached /ready 200");
            }
            System.out.println("  READY 200: " + s);
        }

        String searchTarget = gatewayUrl != null ? gatewayUrl : primarySearch;
        System.out.println("== checking /search on " + searchTarget + " (waiting up to " + gatewayWaitSeconds + "s for gateway convergence)");
        DevopsHttp.Response searchResp = querySearchWithConvergenceRetry(
                http, searchTarget, "love", Duration.ofSeconds(gatewayWaitSeconds), 1_000L);
        if (!Integer.valueOf(200).equals(searchResp.status()) || searchResp.bodyAsMap() == null) {
            throw new IllegalStateException("FAIL: /search returned HTTP " + searchResp.status() + " " + searchResp.error());
        }
        System.out.println("  /search total=" + searchResp.bodyAsMap().get("total")
                + " worker=" + searchResp.header("X-Worker-Id")
                + " version=" + searchResp.header("X-Served-Version"));

        if ("hazelcast".equalsIgnoreCase(backendName)) {
            DevopsHttp.Response partResp = http.get(primarySearch + "/internal/index/partitions", Duration.ofSeconds(10));
            if (!Integer.valueOf(200).equals(partResp.status())) {
                throw new IllegalStateException("FAIL: Design B /internal/index/partitions returned HTTP " + partResp.status());
            }
            System.out.println("  Design B partition diagnostics OK");
        }

        System.out.println("== task ledger matrix");
        TaskMatrixCommand.run(new String[] {"--worker-url", primarySearch});
        System.out.println("E2E SMOKE PASSED");
        return 0;
    }

    static int maxIndexedBooks(DevopsHttp http, List<String> candidateNodes) {
        int max = 0;
        for (String rawNode : candidateNodes) {
            String node = DevopsHttp.stripTrailingSlash(rawNode);
            DevopsHttp.Response idxResp = http.get(node + "/internal/index/status", Duration.ofSeconds(5));
            if (idxResp.is2xx() && idxResp.bodyAsMap() != null
                    && idxResp.bodyAsMap().get("books_indexed") instanceof Number n) {
                max = Math.max(max, n.intValue());
            }
        }
        return max;
    }

    static DevopsHttp.Response querySearchWithConvergenceRetry(DevopsHttp http, String targetBaseUrl,
                                                               String query, Duration maxWait, long pollMs)
            throws InterruptedException {
        return http.waitForGatewaySearch(targetBaseUrl, query, maxWait, pollMs);
    }
}
