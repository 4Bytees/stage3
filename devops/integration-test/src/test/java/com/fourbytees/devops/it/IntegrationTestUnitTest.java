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
