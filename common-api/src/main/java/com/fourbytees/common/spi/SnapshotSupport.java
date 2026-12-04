package com.fourbytees.common.spi;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Optional backend extension (obtained via {@link IndexBackend#extension(Class)}) for index backends
 * that distribute immutable versioned snapshots across nodes (e.g., Design A {@code local-sqlite}).
 * Keeps {@code WorkerApp} and HTTP routes decoupled from concrete backend classes.
 */
public interface SnapshotSupport {

    /** Path to the local database/source artifact used during rebuild publication. */
    String sourcePath();

    /** Publishes and announces a snapshot for {@code version} using {@code publicBaseUrl}. */
    void publishSnapshot(long version, String sourcePath, long publishedAtMs, String publicBaseUrl);

    /** Finds a locally published snapshot file for HTTP download. */
    Optional<Path> findSnapshot(long version);

    /** Returns the latest published snapshot version from cluster coordination metadata. */
    long publishedSnapshotVersion();

    /** Creates the periodic background synchronization task run by the search role. */
    Runnable createSyncTask(String nodeId, AtomicLong lastFreshnessMs);

    /** Interval (ms) for optional periodic auto-publication, or {@code <= 0} if disabled. */
    long autoPublishIntervalMs();
}
