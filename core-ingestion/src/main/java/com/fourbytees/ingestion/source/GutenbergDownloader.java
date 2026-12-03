package com.fourbytees.ingestion.source;

import com.fourbytees.common.config.Env;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class GutenbergDownloader implements BookSource {
    public static final String DEFAULT_TEMPLATE = "https://www.gutenberg.org/cache/epub/%d/pg%d.txt";
    private static final Duration DEFAULT_DOWNLOAD_TIMEOUT = Duration.ofSeconds(30);

    private final HttpClient client;
    private final String template;
    private final int maxAttempts;
    private final Duration downloadTimeout;

    public GutenbergDownloader() {
        this(Env.get("GUTENBERG_URL_TEMPLATE", DEFAULT_TEMPLATE), Env.getInt("DOWNLOAD_MAX_ATTEMPTS", 3));
    }

    public GutenbergDownloader(String template, int maxAttempts) {
        this(template, maxAttempts, DEFAULT_DOWNLOAD_TIMEOUT);
    }

    GutenbergDownloader(String template, int maxAttempts, Duration downloadTimeout) {
        this.template = template;
        this.maxAttempts = Math.max(1, maxAttempts);
        if (downloadTimeout.isZero() || downloadTimeout.isNegative()) {
            throw new IllegalArgumentException("Download timeout must be positive");
        }
        this.downloadTimeout = downloadTimeout;
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    String urlFor(int bookId) {
        int count = 0;
        for (int i = 0; i < template.length() - 1; i++) {
            if (template.charAt(i) == '%' && template.charAt(i + 1) == 'd') count++;
        }
        return count >= 2 ? String.format(template, bookId, bookId) : String.format(template, bookId);
    }

    @Override
    public Fetched fetch(int bookId) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(urlFor(bookId)))
                .timeout(downloadTimeout)
                .GET()
                .build();
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            HttpResponse<String> response = sendWithBodyDeadline(request);
            int status = response.statusCode();
            if (status == 404) {
                throw new BookNotFoundException(bookId);
            }
            if (status == 200) {
                return split(response.body());
            }
            if (attempt == maxAttempts) {
                throw new IOException("HTTP " + status + " for book " + bookId + " after " + maxAttempts + " attempts");
            }
            Thread.sleep(1000L * attempt);
        }
        throw new IOException("Unknown error while downloading book " + bookId);
    }

    private HttpResponse<String> sendWithBodyDeadline(HttpRequest request) throws IOException, InterruptedException {
        CompletableFuture<HttpResponse<String>> exchange =
                client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        CompletableFuture<HttpResponse<String>> deadline = exchange.copy()
                .orTimeout(downloadTimeout.toMillis(), TimeUnit.MILLISECONDS);
        try {
            return deadline.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof TimeoutException) {
                throw new java.net.http.HttpTimeoutException(
                        "HTTP response body exceeded " + downloadTimeout.toMillis() + " ms");
            }
            if (cause instanceof IOException ioException) {
                throw ioException;
            }
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IOException("HTTP download failed", cause);
        } finally {
            if (!exchange.isDone()) {
                exchange.cancel(true);
            }
        }
    }

    public static Fetched split(String fullText) {
        String marker = "*** START OF";
        int markerIndex = fullText.indexOf(marker);
        if (markerIndex != -1) {
            int endOfLine = fullText.indexOf("\n", markerIndex);
            String header = fullText.substring(0, markerIndex).trim();
            String body = endOfLine != -1 ? fullText.substring(endOfLine).trim() : fullText.substring(markerIndex).trim();
            return new Fetched(header, body);
        }
        return new Fetched("HEADER_UNKNOWN", fullText);
    }
}
