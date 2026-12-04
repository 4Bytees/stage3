package com.fourbytees.index.sqlite;

import com.fourbytees.common.http.DeadlineHttpClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.function.LongFunction;

/**
 * Downloads a versioned snapshot (metadata_vN.db), verifies its SHA-256 and size, and applies it to the local
 * SqliteStore in one write transaction (readers see the old or the new index, never a mix).
 * Where to download from is resolved per version (normally from the announcement the publisher put in
 * Hazelcast); {@code SNAPSHOT_URL_TEMPLATE} is only a fallback without checksum.
 */
public final class SnapshotSyncService {
    private static final Logger log = LoggerFactory.getLogger(SnapshotSyncService.class);
    static final Duration DEFAULT_DOWNLOAD_TIMEOUT = Duration.ofSeconds(120);

    /** What the publisher announces for one version. sha256 and sizeBytes may be null/-1 when unknown. */
    public record Announcement(String url, String sha256, long sizeBytes) {}

    private final SqliteStore store;
    private final SqliteSearchBackend reader;
    private final String snapshotUrlTemplate;
    private volatile LongFunction<Announcement> resolver;
    private final HttpClient httpClient;
    private final Duration downloadTimeout;

    public SnapshotSyncService(SqliteStore store, SqliteSearchBackend reader, String snapshotUrlTemplate) {
        this(store, reader, snapshotUrlTemplate, null, DEFAULT_DOWNLOAD_TIMEOUT);
    }

    public SnapshotSyncService(SqliteStore store, SqliteSearchBackend reader, String snapshotUrlTemplate,
                               LongFunction<Announcement> resolver) {
        this(store, reader, snapshotUrlTemplate, resolver, DEFAULT_DOWNLOAD_TIMEOUT);
    }

    SnapshotSyncService(SqliteStore store, SqliteSearchBackend reader, String snapshotUrlTemplate,
                        LongFunction<Announcement> resolver, Duration downloadTimeout) {
        this.store = store;
        this.reader = reader;
        this.snapshotUrlTemplate = snapshotUrlTemplate;
        this.resolver = resolver;
        if (downloadTimeout == null || downloadTimeout.isZero() || downloadTimeout.isNegative()) {
            throw new IllegalArgumentException("Snapshot download timeout must be positive");
        }
        this.downloadTimeout = downloadTimeout;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    /** Lets the worker plug in the Hazelcast-based announcement lookup after construction. */
    public void setResolver(LongFunction<Announcement> resolver) {
        this.resolver = resolver;
    }

    private Announcement announcementFor(long version) {
        LongFunction<Announcement> r = resolver;
        Announcement a = r == null ? null : r.apply(version);
        if (a != null) return a;
        if (snapshotUrlTemplate == null || snapshotUrlTemplate.isBlank()) return null;
        return new Announcement(String.format(snapshotUrlTemplate, version), null, -1L);
    }

    /** @return true if this call loaded {@code targetVersion}. */
    public synchronized boolean syncToVersion(long targetVersion) {
        if (targetVersion <= reader.servedVersion()) {
            return false;
        }
        Announcement ann = announcementFor(targetVersion);
        if (ann == null) {
            log.warn("No announcement or URL template for snapshot v{}; cannot download", targetVersion);
            return false;
        }
        Path tmp = Path.of(store.path() + ".download-v" + targetVersion + "-" + UUID.randomUUID() + ".db");
        long t0 = System.nanoTime();
        try {
            HttpRequest request = HttpRequest.newBuilder().uri(URI.create(ann.url()))
                    .timeout(downloadTimeout).GET().build();
            HttpResponse<Path> response = DeadlineHttpClient.sendToFile(httpClient, request, tmp, downloadTimeout);
            if (response.statusCode() != 200) {
                log.warn("Snapshot v{} download from {} failed with HTTP {}", targetVersion, ann.url(),
                        response.statusCode());
                return false;
            }
            long downloadMs = (System.nanoTime() - t0) / 1_000_000L;
            long size = Files.size(tmp);
            if (size == 0L || (ann.sizeBytes() >= 0 && size != ann.sizeBytes())) {
                log.warn("Snapshot v{} rejected: size {} (expected {})", targetVersion, size, ann.sizeBytes());
                return false;
            }
            if (ann.sha256() != null && !ann.sha256().equalsIgnoreCase(SnapshotStore.sha256(tmp))) {
                log.warn("Snapshot v{} rejected: SHA-256 mismatch (corrupt download); keeping v{}",
                        targetVersion, reader.servedVersion());
                return false;
            }
            long tSwap = System.nanoTime();
            store.replaceContentsFrom(tmp.toAbsolutePath().toString());
            reader.reloadPool();
            reader.markServedVersion(targetVersion);
            log.info("Applied snapshot v{}: download {} ms, verify+swap {} ms, {} bytes",
                    targetVersion, downloadMs, (System.nanoTime() - tSwap) / 1_000_000L, size);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            log.error("Failed to sync snapshot v{} from {}: {}", targetVersion, ann.url(), e.toString());
            return false;
        } finally {
            try {
                Files.deleteIfExists(tmp);
                SqliteStore.deleteDatabaseFiles(tmp.toString());
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }
}
