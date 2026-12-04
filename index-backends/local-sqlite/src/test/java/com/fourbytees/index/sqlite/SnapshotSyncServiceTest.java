package com.fourbytees.index.sqlite;

import com.fourbytees.common.model.BookMetadata;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotSyncServiceTest {
    @TempDir
    Path tempDir;

    @Test
    void cancelsHangingSnapshotBodyAtDeadlineWithoutHanging() throws Exception {
        Path localDb = tempDir.resolve("local-timeout.db");
        SqliteStore store = new SqliteStore(localDb.toString());
        SqliteSearchBackend reader = new SqliteSearchBackend(localDb.toString(), 1);

        CountDownLatch releaseServer = new CountDownLatch(1);
        try (ServerSocket serverSocket = new ServerSocket(0)) {
            int port = serverSocket.getLocalPort();
            Thread serverThread = new Thread(() -> {
                try (Socket client = serverSocket.accept()) {
                    OutputStream out = client.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                            + "Content-Type: application/octet-stream\r\n"
                            + "Content-Length: 65536\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
                    out.flush();
                    releaseServer.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }, "hanging-snapshot-server");
            serverThread.setDaemon(true);
            serverThread.start();

            SnapshotSyncService sync = new SnapshotSyncService(
                    store,
                    reader,
                    "",
                    v -> new SnapshotSyncService.Announcement(
                            "http://127.0.0.1:" + port + "/internal/snapshot/" + v, null, -1L),
                    Duration.ofMillis(250));

            long startedAt = System.nanoTime();
            boolean applied = sync.syncToVersion(1L);
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;

            assertFalse(applied, "hanging snapshot download must fail at deadline");
            assertEquals(0L, reader.servedVersion());
            assertTrue(elapsedMs < 2_000L, "sync should abort near 250ms deadline, took " + elapsedMs + "ms");
        } finally {
            releaseServer.countDown();
            reader.close();
        }
    }

    @Test
    void downloadsVerifiesSha256AndAppliesValidSnapshotAndRejectsCorruptChecksum() throws Exception {
        Path sourceDb = tempDir.resolve("source.db");
        SqliteStore sourceStore = new SqliteStore(sourceDb.toString());
        sourceStore.saveBookIndex(new BookMetadata(7, "Synced Book", "Author X", "en", 1999),
                Map.of("voyage", List.of(1, 5)));

        SnapshotStore snapshotStore = new SnapshotStore(tempDir.resolve("snapshots").toString());
        Path snapshotFile = snapshotStore.publishSnapshot(2L, sourceDb.toString());
        byte[] snapshotBytes = Files.readAllBytes(snapshotFile);
        String validSha = SnapshotStore.sha256(snapshotFile);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/snapshot/2", exchange -> {
            exchange.sendResponseHeaders(200, snapshotBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(snapshotBytes);
            } catch (IOException ignored) {
            }
        });
        server.start();

        Path targetDb = tempDir.resolve("target.db");
        SqliteStore targetStore = new SqliteStore(targetDb.toString());
        SqliteSearchBackend targetReader = new SqliteSearchBackend(targetDb.toString(), 1);
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/internal/snapshot/2";

            SnapshotSyncService corruptSync = new SnapshotSyncService(
                    targetStore, targetReader, "",
                    v -> new SnapshotSyncService.Announcement(url, "0000000000000000", snapshotBytes.length),
                    Duration.ofSeconds(5));
            assertFalse(corruptSync.syncToVersion(2L), "mismatched SHA-256 must be rejected");
            assertEquals(0L, targetReader.servedVersion());

            SnapshotSyncService validSync = new SnapshotSyncService(
                    targetStore, targetReader, "",
                    v -> new SnapshotSyncService.Announcement(url, validSha, snapshotBytes.length),
                    Duration.ofSeconds(5));
            assertTrue(validSync.syncToVersion(2L));
            assertEquals(2L, targetReader.servedVersion());
            assertEquals(1, targetReader.search("voyage", null, null, null, 0, 10).total());
        } finally {
            targetReader.close();
            server.stop(0);
        }
    }
}
