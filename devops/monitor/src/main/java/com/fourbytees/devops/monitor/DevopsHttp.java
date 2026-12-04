package com.fourbytees.devops.monitor;

import com.fourbytees.common.http.DeadlineHttpClient;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Typed HTTP client wrapper built on {@link DeadlineHttpClient} for devops monitoring,
 * benchmarks, chaos experiments, and cluster integration checks.
 */
public final class DevopsHttp {
    public record Response(
            Integer status,
            double latencyMs,
            Map<String, String> headers,
            String rawBody,
            Object jsonBody,
            String error
    ) {
        public String header(String name) {
            if (headers == null || name == null) return "";
            String target = name.toLowerCase(Locale.ROOT);
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if (entry.getKey().toLowerCase(Locale.ROOT).equals(target)) {
                    return entry.getValue();
                }
            }
            return "";
        }

        @SuppressWarnings("unchecked")
        public Map<String, Object> bodyAsMap() {
            return jsonBody instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        }

        public boolean is2xx() {
            return status != null && status >= 200 && status < 300;
        }
    }

    private final HttpClient client;
    private final Gson gson = new Gson();

    public DevopsHttp() {
        this(Duration.ofSeconds(5));
    }

    public DevopsHttp(Duration connectTimeout) {
        this.client = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public Response get(String url, Duration timeout) {
        return request("GET", url, null, Map.of(), timeout);
    }

    public Response get(String url, Map<String, String> headers, Duration timeout) {
        return request("GET", url, null, headers, timeout);
    }

    public Response post(String url, Object payload, Duration timeout) {
        return request("POST", url, payload, Map.of(), timeout);
    }

    public Response post(String url, Object payload, Map<String, String> headers, Duration timeout) {
        return request("POST", url, payload, headers, timeout);
    }

    public Response request(String method, String url, Object payload, Map<String, String> extraHeaders, Duration timeout) {
        long t0 = System.nanoTime();
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(timeout)
                    .header("Accept", "application/json");
            if (extraHeaders != null) {
                extraHeaders.forEach(builder::header);
            }
            if (payload != null) {
                String json = payload instanceof String s ? s : gson.toJson(payload);
                builder.header("Content-Type", "application/json");
                builder.method(method, HttpRequest.BodyPublishers.ofString(json));
            } else {
                builder.method(method, HttpRequest.BodyPublishers.noBody());
            }

            HttpResponse<String> response = DeadlineHttpClient.sendString(client, builder.build(), timeout);
            double latencyMs = (System.nanoTime() - t0) / 1_000_000.0;
            Map<String, String> headers = new LinkedHashMap<>();
            response.headers().map().forEach((k, v) -> {
                if (v != null && !v.isEmpty()) {
                    headers.put(k, String.join(", ", v));
                }
            });
            String raw = response.body() == null ? "" : response.body();
            Object parsed = tryParseJson(raw);
            return new Response(response.statusCode(), latencyMs, headers, raw, parsed, "");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            double latencyMs = (System.nanoTime() - t0) / 1_000_000.0;
            return new Response(null, latencyMs, Map.of(), "", null, "Interrupted: " + e.getMessage());
        } catch (Exception e) {
            double latencyMs = (System.nanoTime() - t0) / 1_000_000.0;
            return new Response(null, latencyMs, Map.of(), "", null, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private Object tryParseJson(String raw) {
        if (raw == null || raw.isBlank()) return null;
        try {
            JsonElement element = JsonParser.parseString(raw);
            if (element.isJsonObject()) {
                return gson.fromJson(element, Map.class);
            }
            if (element.isJsonArray()) {
                return gson.fromJson(element, java.util.List.class);
            }
            return raw;
        } catch (RuntimeException e) {
            return raw;
        }
    }

    public static String stripTrailingSlash(String url) {
        if (url == null) return "";
        String out = url.trim();
        while (out.endsWith("/")) {
            out = out.substring(0, out.length() - 1);
        }
        return out;
    }

    public static String encodeParam(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    /**
     * Bounded retry loop waiting for the public Nginx/Consul-Template gateway to converge after
     * workers flip to {@code /ready 200}. Retries only transient upstream propagation responses
     * ({@code null}/connection error, HTTP {@code 502}, or HTTP {@code 503}).
     */
    public Response waitForGatewaySearch(String targetBaseUrl, String query, Duration maxWait, long pollMs)
            throws InterruptedException {
        String url = stripTrailingSlash(targetBaseUrl) + "/search?q=" + encodeParam(query);
        long deadlineNanos = System.nanoTime() + Math.max(1L, maxWait.toNanos());
        long sleepMs = Math.max(50L, pollMs);
        Response last = null;
        while (true) {
            last = get(url, Duration.ofSeconds(10));
            Integer st = last.status();
            if (st != null && st != 502 && st != 503) {
                return last;
            }
            if (System.nanoTime() >= deadlineNanos) {
                return last;
            }
            long remainingMs = Math.max(1L, (deadlineNanos - System.nanoTime()) / 1_000_000L);
            Thread.sleep(Math.min(sleepMs, remainingMs));
        }
    }
}
