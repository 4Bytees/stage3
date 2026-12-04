package com.fourbytees.worker.discovery;

import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsulServiceRegistrarTimeoutTest {

    @Test
    void registerCancelsWhenConsulStallsMidResponseBody() throws Exception {
        CountDownLatch releaseServer = new CountDownLatch(1);
        try (ServerSocket serverSocket = new ServerSocket(0)) {
            int port = serverSocket.getLocalPort();
            Thread server = new Thread(() -> {
                try (Socket client = serverSocket.accept()) {
                    OutputStream out = client.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write("partial".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    releaseServer.await(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }, "hanging-consul-server");
            server.setDaemon(true);
            server.start();

            ConsulServiceRegistrar registrar = new ConsulServiceRegistrar(
                    "127.0.0.1", port, "search-worker", "worker-timeout", "10.0.0.5", 7000,
                    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build(),
                    Duration.ofMillis(200));

            long startedAt = System.nanoTime();
            assertThrows(IllegalStateException.class, registrar::register);
            long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L;
            assertTrue(elapsedMs < 1_500L, "Consul register must abort near 200ms deadline, took " + elapsedMs + "ms");
        } finally {
            releaseServer.countDown();
        }
    }
}
