package com.fourbytees.index.sqlite;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

/**
 * Downloads a versioned SQLite snapshot (metadata_vN.db) and applies it atomically
 * to the local SqliteStore and SqliteSearchBackend.
 */
public final class SnapshotSyncService {
    private static final Logger log = LoggerFactory.getLogger(SnapshotSyncService.class);

    private final SqliteStore store;
    private final SqliteSearchBackend reader;
    private final String snapshotUrlTemplate;
    private final HttpClient httpClient;

    public SnapshotSyncService(SqliteStore store, SqliteSearchBackend reader, String snapshotUrlTemplate) {
        this.store = store;
        this.reader = reader;
        this.snapshotUrlTemplate = snapshotUrlTemplate;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
    }

    public synchronized boolean syncToVersion(long targetVersion) {
        if (targetVersion <= reader.servedVersion()) {
            return false;
        }
        if (snapshotUrlTemplate == null || snapshotUrlTemplate.isBlank()) {
            log.warn("No snapshot URL template configured; cannot download version {}", targetVersion);
            return false;
        }

        String url = String.format(snapshotUrlTemplate, targetVersion);
        Path tempSnapshot = Path.of(store.path() + ".download-v" + targetVersion + "-" + UUID.randomUUID() + ".db");
        long t0 = System.nanoTime();

        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .timeout(Duration.ofSeconds(30))
                    .GET()
                    .build();

            HttpResponse<InputStream> response = httpClient.send(request, HttpResponse.BodyHandlers.ofInputStream());
            if (response.statusCode() != 200) {
                log.warn("Snapshot download failed for version {} from {} with HTTP {}",
                        targetVersion, url, response.statusCode());
                return false;
            }

            try (InputStream in = response.body()) {
                Files.copy(in, tempSnapshot);
            }

            if (!Files.exists(tempSnapshot) || Files.size(tempSnapshot) == 0L) {
                log.warn("Downloaded snapshot for version {} is empty", targetVersion);
                return false;
            }

            store.replaceContentsFrom(tempSnapshot.toAbsolutePath().toString());
            reader.reloadPool();
            reader.markServedVersion(targetVersion);

            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            log.info("Applied snapshot v{} in {} ms (servedVersion={})",
                    targetVersion, elapsedMs, reader.servedVersion());
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while syncing snapshot v{}", targetVersion);
            return false;
        } catch (Exception e) {
            log.error("Failed to sync snapshot v{} from {}: {}", targetVersion, url, e.getMessage());
            return false;
        } finally {
            try {
                SqliteStore.deleteDatabaseFiles(tempSnapshot.toString());
                Files.deleteIfExists(tempSnapshot);
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }
}