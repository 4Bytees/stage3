package com.fourbytees.devops.it;

import com.fourbytees.devops.monitor.RunArtifacts;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IntegrationTestUnitTest {
    @TempDir
    Path tempDir;

    @Test
    void verifyWorkersAndDiscoveryWriteStructuredArtifactsAgainstMockHttpEndpoints() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ingest/1", ex -> respond(ex, 200, "{\"book_id\":1,\"status\":\"downloaded\",\"task_id\":\"t-1\"}"));
        server.createContext("/internal/index/update/1", ex -> respond(ex, 200, "{\"book_id\":1,\"index\":\"updated\"}"));
        server.createContext("/search", ex -> respond(ex, 200, "{\"total\":1,\"results\":[{\"book_id\":1}]}"));
        server.createContext("/internal/roles", ex -> respond(ex, 200, "{\"active\":[\"search\"]}"));
        server.createContext("/v1/health/service/search-worker", ex -> respond(ex, 200,
                "[{\"Service\":{\"ID\":\"worker-1\",\"Address\":\"127.0.0.1\",\"Port\":7001},\"Checks\":[{\"Status\":\"passing\"}]}]"));
        server.start();

        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            Path workersJson = tempDir.resolve("workers.json");
            RunArtifacts.writeJson(workersJson, Map.of(
                    "ingest", List.of(Map.of("base_url", base, "book_id", 1)),
                    "index", List.of(Map.of("base_url", base, "book_id", 1)),
                    "search", List.of(Map.of("base_url", base, "query", "commonterm")),
                    "role_worker", Map.of("base_url", base)
            ));

            Path runsDir = tempDir.resolve("runs");
            int rc1 = VerifyWorkersAndRolesCommand.run(new String[] {
                    "--workers-json", workersJson.toString(),
                    "--run-id", "test-matrix",
                    "--runs-dir", runsDir.toString()
            });
            assertEquals(0, rc1);
            assertTrue(Files.isRegularFile(runsDir.resolve("test-matrix/worker-matrix.json")));
            assertTrue(Files.isRegularFile(runsDir.resolve("test-matrix/worker-matrix.csv")));
            assertTrue(Files.isRegularFile(runsDir.resolve("test-matrix/worker-matrix.md")));

            int rc2 = VerifyDiscoveryLifecycleCommand.run(new String[] {
                    "--consul-url", base,
                    "--gateway-url", base,
                    "--duration-seconds", "1",
                    "--interval-seconds", "0.3",
                    "--run-id", "test-discovery",
                    "--runs-dir", runsDir.toString()
            });
            assertEquals(0, rc2);
            assertTrue(Files.isRegularFile(runsDir.resolve("test-discovery/discovery-lifecycle.json")));
            assertTrue(Files.isRegularFile(runsDir.resolve("test-discovery/discovery-lifecycle.csv")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void everyIntegrationSubcommandSupportsHelpAndE2eSmokeRetriesTransientGateway502() throws Exception {
        for (String cmd : List.of("e2e-smoke", "verify-workers-roles", "verify-discovery")) {
            assertEquals(0, IntegrationTestMain.dispatch(new String[] {cmd, "--help"}), cmd + " --help");
            assertEquals(0, IntegrationTestMain.dispatch(new String[] {cmd, "-h"}), cmd + " -h");
        }

        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        HttpServer gw = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        gw.createContext("/search", ex -> {
            int n = attempts.incrementAndGet();
            if (n <= 2) {
                respond(ex, 502, "{\"error\":\"Bad Gateway\"}");
            } else {
                respond(ex, 200, "{\"total\":3,\"results\":[]}");
            }
        });
        gw.start();
        try {
            String base = "http://127.0.0.1:" + gw.getAddress().getPort();
            var resp = E2eSmokeCommand.querySearchWithConvergenceRetry(
                    new com.fourbytees.devops.monitor.DevopsHttp(), base, "love",
                    java.time.Duration.ofSeconds(5), 50L);
            assertEquals(200, resp.status());
            assertEquals(3, attempts.get());
        } finally {
            gw.stop(0);
        }
    }

    @Test
    void discoveryLifecycleComputesConsulAndGatewayPropagationDurations() {
        List<Map<String, Object>> events = List.of(
                Map.of("event", "removed_search_role", "epoch_ms", 10_000L, "worker_id", "worker-w3"),
                Map.of("event", "restored_search_role", "epoch_ms", 20_000L, "worker_id", "worker-w3")
        );
        List<Map<String, Object>> observations = List.of(
                Map.of("epoch_ms", 11_000L, "passing_service_ids", "worker-w3;worker-w4", "gateway_http_status", 200, "gateway_worker_id", "worker-w3"),
                Map.of("epoch_ms", 13_200L, "passing_service_ids", "worker-w4", "gateway_http_status", 200, "gateway_worker_id", "worker-w4"),
                Map.of("epoch_ms", 22_500L, "passing_service_ids", "worker-w3;worker-w4", "gateway_http_status", 200, "gateway_worker_id", "worker-w3")
        );
        Map<String, Object> summary = VerifyDiscoveryLifecycleCommand.computePropagationSummary(
                "worker-w3", events, observations);
        assertEquals(3_200L, summary.get("consul_deregistration_ms"));
        assertEquals(2_500L, summary.get("consul_reregistration_ms"));
        assertEquals(1, summary.get("gateway_routed_to_removed_worker_after_toggle_count"));
        assertEquals(1_000L, summary.get("gateway_last_routed_to_removed_worker_after_ms"));
        assertEquals(0, summary.get("gateway_5xx_count"));
    }

    @Test
    void maxIndexedBooksQueriesAllNodesAndTakesMaximumAcrossMultipleIndexers() throws Exception {
        java.util.concurrent.atomic.AtomicInteger hits1 = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger hits2 = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger hits3 = new java.util.concurrent.atomic.AtomicInteger();

        HttpServer node1 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpServer node2 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpServer node3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);

        node1.createContext("/internal/index/status", ex -> {
            hits1.incrementAndGet();
            respond(ex, 200, "{\"books_indexed\":3}");
        });
        node2.createContext("/internal/index/status", ex -> {
            hits2.incrementAndGet();
            respond(ex, 200, "{\"books_indexed\":10}");
        });
        node3.createContext("/internal/index/status", ex -> {
            hits3.incrementAndGet();
            respond(ex, 503, "{\"error\":\"Service Unavailable\"}");
        });

        node1.start();
        node2.start();
        node3.start();
        try {
            String url1 = "http://127.0.0.1:" + node1.getAddress().getPort();
            String url2 = "http://127.0.0.1:" + node2.getAddress().getPort();
            String url3 = "http://127.0.0.1:" + node3.getAddress().getPort();

            int max = E2eSmokeCommand.maxIndexedBooks(
                    new com.fourbytees.devops.monitor.DevopsHttp(), List.of(url1, url2, url3));
            assertEquals(10, max);
            assertEquals(1, hits1.get());
            assertEquals(1, hits2.get());
            assertEquals(1, hits3.get());
        } finally {
            node1.stop(0);
            node2.stop(0);
            node3.stop(0);
        }
    }

    @Test
    void verifyWorkersAndRolesEnforcesRealRoleTransitionAndRejectsNoOp() {
        assertEquals(List.of("crawl", "index"),
                VerifyWorkersAndRolesCommand.resolveTemporaryRoles(List.of("search"), List.of()));
        assertEquals(List.of("search"),
                VerifyWorkersAndRolesCommand.resolveTemporaryRoles(List.of("crawl", "index"), List.of()));
        assertEquals(List.of("crawl"),
                VerifyWorkersAndRolesCommand.resolveTemporaryRoles(List.of("search"), List.of("crawl")));

        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                VerifyWorkersAndRolesCommand.resolveTemporaryRoles(List.of("search"), List.of("search")));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                VerifyWorkersAndRolesCommand.resolveTemporaryRoles(List.of("crawl", "index"), List.of("index", "crawl")));
    }

    private static void respond(com.sun.net.httpserver.HttpExchange ex, int status, String json) throws java.io.IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.getResponseHeaders().set("X-Worker-Id", "worker-mock");
        ex.getResponseHeaders().set("X-Node-Host", "mock-host");
        ex.getResponseHeaders().set("X-Served-Version", "1");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }
}
