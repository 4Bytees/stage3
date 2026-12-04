package com.fourbytees.devops.automation;

import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.DevopsHttp;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reproducibly seeds book IDs from a file (e.g. {@code seed/book_ids.txt}) round-robin across crawl nodes
 * using {@link DevopsHttp}, bounded retries, and explicit publication/error accounting.
 */
public final class SeedCommand {
    public record SeedReport(int total, int acceptedOrDownloaded, int publishPending, int failed) {}

    private SeedCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-automation.jar seed --nodes <url1,url2,...> [options]");
            System.out.println("Options:");
            System.out.println("  --nodes <u1,u2,...>      Comma-separated crawl worker URLs (round-robin)");
            System.out.println("  --file <path>            File with one book ID per line (default: seed/book_ids.txt)");
            System.out.println("  --retries <int>          Max retry attempts per book (default: 3)");
            System.out.println("  --timeout-seconds <int>  Per-request HTTP timeout in seconds (default: 15)");
            return 0;
        }
        Path file = Path.of(parser.get("file", "seed/book_ids.txt"));
        List<String> nodes = parser.getCsvList("nodes", "");
        if (nodes.isEmpty()) {
            nodes = parser.positionals();
        }
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("Usage: seed --file seed/book_ids.txt --nodes http://host1:7001,http://host2:7002 [--retries 3]");
        }
        int retries = Math.max(1, parser.getInt("retries", 3));
        Duration timeout = Duration.ofSeconds(Math.max(1, parser.getInt("timeout-seconds", 15)));
        SeedReport report = seedFromFile(file, nodes, retries, timeout);
        System.out.printf("Seed summary: total=%d accepted_or_downloaded=%d publish_pending=%d failed=%d%n",
                report.total(), report.acceptedOrDownloaded(), report.publishPending(), report.failed());
        return report.failed() == 0 ? 0 : 1;
    }

    public static SeedReport seedFromFile(Path file, List<String> nodes, int maxRetries, Duration timeout) throws Exception {
        List<Integer> bookIds = readBookIds(file);
        DevopsHttp http = new DevopsHttp();
        int ok = 0;
        int publishPending = 0;
        int failed = 0;
        for (int i = 0; i < bookIds.size(); i++) {
            int bookId = bookIds.get(i);
            String base = DevopsHttp.stripTrailingSlash(nodes.get(i % nodes.size()));
            DevopsHttp.Response response = null;
            for (int attempt = 1; attempt <= maxRetries; attempt++) {
                response = http.post(base + "/ingest/" + bookId, null, timeout);
                if (response.status() != null && (response.status() == 200 || response.status() == 202)) {
                    break;
                }
                if (attempt < maxRetries) {
                    Thread.sleep(250L * attempt);
                }
            }
            Integer status = response == null ? null : response.status();
            Map<String, Object> body = response == null ? null : response.bodyAsMap();
            String bodyStatus = body != null && body.get("status") != null ? String.valueOf(body.get("status")) : "";
            if (status != null && (status == 200 || status == 202)) {
                ok++;
                System.out.printf("book %d -> %s : HTTP %d (%s)%n", bookId, base, status, bodyStatus);
            } else if ("publish_pending".equals(bodyStatus)) {
                publishPending++;
                System.out.printf("book %d -> %s : HTTP %s (publish_pending)%n", bookId, base, status);
            } else {
                failed++;
                System.out.printf("book %d -> %s : FAILED HTTP %s (%s)%n", bookId, base, status,
                        response == null ? "" : response.error());
            }
        }
        return new SeedReport(bookIds.size(), ok, publishPending, failed);
    }

    public static List<Integer> readBookIds(Path file) throws Exception {
        List<Integer> ids = new ArrayList<>();
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            String trimmed = line.trim();
            if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                ids.add(Integer.parseInt(trimmed));
            }
        }
        return ids;
    }
}
