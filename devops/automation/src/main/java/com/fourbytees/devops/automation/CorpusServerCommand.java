package com.fourbytees.devops.automation;

import com.fourbytees.devops.monitor.ArgParser;
import com.sun.net.httpserver.HttpServer;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

/**
 * Serves the deterministic realistic Gutenberg-compatible corpus over HTTP for benchmarks and chaos runs.
 * Supports both {@code /<id>} and {@code /cache/epub/<id>/pg<id>.txt} path styles.
 */
public final class CorpusServerCommand {
    private CorpusServerCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        String bind = parser.get("bind", "0.0.0.0");
        int port = parser.getInt("port", 8090);
        int wordsPerBook = parser.getInt("words-per-book", DeterministicCorpusGenerator.DEFAULT_WORDS_PER_BOOK);
        int vocabSize = parser.getInt("vocab-size", DeterministicCorpusGenerator.DEFAULT_VOCAB_SIZE);
        long seed = parser.getLong("seed", DeterministicCorpusGenerator.DEFAULT_SEED);

        DeterministicCorpusGenerator generator = new DeterministicCorpusGenerator(wordsPerBook, vocabSize, seed);
        HttpServer server = startServer(bind, port, generator);
        System.out.printf("Serving deterministic corpus on http://%s:%d (words=%d, vocab=%d, seed=%d)%n",
                bind, server.getAddress().getPort(), wordsPerBook, vocabSize, seed);

        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(1);
            shutdown.countDown();
        }, "corpus-server-shutdown"));
        shutdown.await();
        return 0;
    }

    public static HttpServer startServer(String bind, int port, DeterministicCorpusGenerator generator) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress(bind, port), 0);
        server.setExecutor(Executors.newFixedThreadPool(Math.max(4, Runtime.getRuntime().availableProcessors())));
        server.createContext("/", exchange -> {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                exchange.close();
                return;
            }
            Integer bookId = parseBookIdFromPath(exchange.getRequestURI().getPath());
            if (bookId == null || bookId <= 0) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            byte[] payload = generator.generateBook(bookId).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });
        server.start();
        return server;
    }

    static Integer parseBookIdFromPath(String path) {
        if (path == null || path.isBlank()) return null;
        String trimmed = path.replaceAll("^/+|/+$", "");
        if (trimmed.isEmpty()) return null;
        String[] segments = trimmed.split("/");
        String last = segments[segments.length - 1];
        if (last.startsWith("pg") && last.endsWith(".txt")) {
            last = last.substring(2, last.length() - 4);
        }
        try {
            return Integer.parseInt(last);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
