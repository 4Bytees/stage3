package com.fourbytees.ingestion.source;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GutenbergDownloaderTest {
    @Test
    void cancelsSlowResponseBodyWhenDownloadDeadlineExpires() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        ExecutorService serverExecutor = Executors.newSingleThreadExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/book/7", exchange -> {
            byte[] firstChunk = "partial".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, 0);
            try {
                exchange.getResponseBody().write(firstChunk);
                exchange.getResponseBody().flush();
                Thread.sleep(2_000);
                exchange.getResponseBody().write(" body".getBytes(StandardCharsets.UTF_8));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException ignored) {
            } finally {
                exchange.close();
            }
        });
        server.start();

        try {
            String template = "http://127.0.0.1:" + server.getAddress().getPort() + "/book/%d";
            GutenbergDownloader downloader = new GutenbergDownloader(template, 1, Duration.ofMillis(200));
            long startedAt = System.nanoTime();
            assertThrows(IOException.class, () -> downloader.fetch(7));
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000;
            assertTrue(elapsedMs < 1_500, "download should terminate near its body deadline");
        } finally {
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }
}
