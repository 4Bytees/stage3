package com.fourbytees.worker;

import com.fourbytees.common.coord.hz.HazelcastCoordination;
import com.fourbytees.common.coord.hz.HazelcastNode;
import com.fourbytees.common.coord.hz.HazelcastSettings;
import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.index.sqlite.LocalSqliteBackendFactory;
import com.fourbytees.ingestion.source.BookSource;
import com.fourbytees.worker.config.WorkerConfig;
import com.google.gson.Gson;
import com.hazelcast.core.HazelcastInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerReadinessHttpTest {
    @TempDir
    Path tempDir;

    @Test
    @SuppressWarnings("unchecked")
    void readinessRequiresSearchRoleAndLocallyServedPublishedSnapshot() throws Exception {
        int hzPort = freePort();
        int httpPort = freePort();
        String oldDbPath = System.getProperty("SQLITE_DB_PATH");
        System.setProperty("SQLITE_DB_PATH", tempDir.resolve("worker-index.db").toString());

        HazelcastInstance hz = HazelcastNode.start(new HazelcastSettings(
                "readiness-" + UUID.randomUUID(), "ready-worker", hzPort, true,
                List.of("127.0.0.1:" + hzPort), "tcp", "127.0.0.1",
                "127.0.0.1:" + hzPort, 1, 1, 5, 0, 1_000));
        WorkerApp app = null;
        try {
            WorkerConfig config = new WorkerConfig(httpPort, Set.of("search"), "local-sqlite", "hazelcast",
                    tempDir.resolve("datalake").toString(), "vm://noop", 60_000, 3,
                    false, true, 1L, "worker-readiness", "node-readiness",
                    false, "localhost", 8500, "127.0.0.1", httpPort);
            BookSource source = id -> new BookSource.Fetched("", "");
            app = new WorkerApp(config, new NodeIdentity("ready-worker", "ready-worker", "127.0.0.1",
                    1L, Instant.now()), new HazelcastCoordination(hz), hz, new NoopJms(), source);
            app.start();

            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> initiallyReady = getReady(client, httpPort);
            assertEquals(200, initiallyReady.statusCode(), initiallyReady.body());
            assertEquals("worker-readiness", initiallyReady.headers().firstValue("X-Worker-Id").orElseThrow());
            assertEquals("node-readiness", initiallyReady.headers().firstValue("X-Node-Host").orElseThrow());

            new HazelcastCoordination(hz).<String, String>map(SystemConstants.MAP_INDEX_META)
                    .put(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY, "2");
            app.backend().extension(LocalSqliteBackendFactory.LocalSqliteExtras.class)
                    .map(LocalSqliteBackendFactory.LocalSqliteExtras.class::cast)
                    .orElseThrow().sqliteReader().markServedVersion(1);
            HttpResponse<String> withinTolerance = getReady(client, httpPort);
            assertEquals(200, withinTolerance.statusCode(), withinTolerance.body());

            new HazelcastCoordination(hz).<String, String>map(SystemConstants.MAP_INDEX_META)
                    .put(SystemConstants.INDEX_SNAPSHOT_VERSION_KEY, "3");
            HttpResponse<String> stale = getReady(client, httpPort);
            assertEquals(503, stale.statusCode(), stale.body());
            Map<String, Object> staleBody = new Gson().fromJson(stale.body(), Map.class);
            assertTrue(staleBody.get("reasons").toString().contains("behind published version 3"));

            app.backend().extension(LocalSqliteBackendFactory.LocalSqliteExtras.class)
                    .map(LocalSqliteBackendFactory.LocalSqliteExtras.class::cast)
                    .orElseThrow().sqliteReader().markServedVersion(3);
            HttpResponse<String> synchronizedResponse = getReady(client, httpPort);
            assertEquals(200, synchronizedResponse.statusCode(), synchronizedResponse.body());
        } finally {
            if (app != null) app.stop();
            if (hz.getLifecycleService().isRunning()) hz.shutdown();
            if (oldDbPath == null) System.clearProperty("SQLITE_DB_PATH");
            else System.setProperty("SQLITE_DB_PATH", oldDbPath);
        }
    }

    private static HttpResponse<String> getReady(HttpClient client, int port) throws Exception {
        return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/ready"))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class NoopJms extends JmsSupplier {
        private NoopJms() {
            super("tcp://127.0.0.1:1");
        }

        @Override
        public synchronized javax.jms.Connection connection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker used in readiness test");
        }

        @Override
        public javax.jms.Connection openDedicatedConnection() throws javax.jms.JMSException {
            throw new javax.jms.JMSException("No broker used in readiness test");
        }

        @Override
        public Sender sender() {
            return (queue, payload, persistent) -> {};
        }

        @Override
        public synchronized void close() {
        }
    }
}
