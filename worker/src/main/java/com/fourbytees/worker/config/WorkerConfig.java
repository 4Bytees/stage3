package com.fourbytees.worker.config;

import com.fourbytees.common.config.Env;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

public class WorkerConfig {
    public static final Set<String> KNOWN_ROLES = Set.of("crawl", "index", "search");

    public final int port;
    public final Set<String> initialRoles;
    public final String indexBackend;
    public final String documentStore;
    public final String datalakePath;
    public final String activeMqUrl;
    public final long crawlLeaseMs;
    public final int crawlMaxAttempts;
    public final boolean traceSearch;
    public final boolean strictReady;
    public final long readyVersionTolerance;
    public final String workerId;
    public final String nodeHost;
    public final boolean consulEnabled;
    public final String consulHost;
    public final int consulPort;
    public final String advertiseHost;
    public final int advertisePort;
    public final String snapshotAdvertiseHost;
    public final int snapshotAdvertisePort;

    public WorkerConfig() {
        this(Env.getInt("PORT", 7000), parseRoles(Env.get("ROLES", "crawl,index,search")),
                Env.get("INDEX_BACKEND", "local-sqlite"), Env.get("DOCUMENT_STORE", "hazelcast"),
                Env.get("DATALAKE_PATH", "./data/datalake"), Env.get("ACTIVEMQ_URL", "tcp://localhost:61616"),
                Env.getLong("CRAWL_LEASE_MS", 120_000), Env.getInt("CRAWL_MAX_ATTEMPTS", 3),
                Env.getBool("TRACE_SEARCH", false), Env.getBool("READY_STRICT", true),
                Env.getLong("READY_VERSION_TOLERANCE", 0L),
                Env.get("WORKER_ID", Env.get("NODE_ID", "")),
                Env.get("NODE_HOST", Env.get("NODE_ADDRESS", "")),
                Env.getBool("CONSUL_ENABLED", false), Env.get("CONSUL_HOST", "localhost"),
                Env.getInt("CONSUL_PORT", 8500),
                Env.get("ADVERTISE_HOST", Env.get("NODE_HOST", Env.get("NODE_ADDRESS", "localhost"))),
                Env.getInt("ADVERTISE_PORT", Env.getInt("PORT", 7000)),
                Env.get("SNAPSHOT_ADVERTISE_HOST",
                        Env.get("ADVERTISE_HOST", Env.get("NODE_HOST", Env.get("NODE_ADDRESS", "localhost")))),
                Env.getInt("SNAPSHOT_ADVERTISE_PORT",
                        Env.getInt("ADVERTISE_PORT", Env.getInt("PORT", 7000))));
    }

    public WorkerConfig(int port, Set<String> initialRoles, String indexBackend, String documentStore,
                        String datalakePath, String activeMqUrl, long crawlLeaseMs, int crawlMaxAttempts,
                        boolean traceSearch, boolean strictReady) {
        this(port, initialRoles, indexBackend, documentStore, datalakePath, activeMqUrl,
                crawlLeaseMs, crawlMaxAttempts, traceSearch, strictReady, 0L, "", "", false,
                "localhost", 8500, "localhost", port);
    }

    public WorkerConfig(int port, Set<String> initialRoles, String indexBackend, String documentStore,
                        String datalakePath, String activeMqUrl, long crawlLeaseMs, int crawlMaxAttempts,
                        boolean traceSearch, boolean strictReady, long readyVersionTolerance,
                        String workerId, String nodeHost, boolean consulEnabled, String consulHost, int consulPort,
                        String advertiseHost, int advertisePort) {
        this(port, initialRoles, indexBackend, documentStore, datalakePath, activeMqUrl, crawlLeaseMs,
                crawlMaxAttempts, traceSearch, strictReady, readyVersionTolerance, workerId, nodeHost,
                consulEnabled, consulHost, consulPort, advertiseHost, advertisePort, advertiseHost, advertisePort);
    }

    public WorkerConfig(int port, Set<String> initialRoles, String indexBackend, String documentStore,
                        String datalakePath, String activeMqUrl, long crawlLeaseMs, int crawlMaxAttempts,
                        boolean traceSearch, boolean strictReady, long readyVersionTolerance,
                        String workerId, String nodeHost, boolean consulEnabled, String consulHost, int consulPort,
                        String advertiseHost, int advertisePort, String snapshotAdvertiseHost,
                        int snapshotAdvertisePort) {
        this.port = port;
        this.initialRoles = initialRoles;
        this.indexBackend = indexBackend;
        this.documentStore = documentStore;
        this.datalakePath = datalakePath;
        this.activeMqUrl = activeMqUrl;
        this.crawlLeaseMs = crawlLeaseMs;
        this.crawlMaxAttempts = crawlMaxAttempts;
        this.traceSearch = traceSearch;
        this.strictReady = strictReady;
        if (readyVersionTolerance < 0) {
            throw new IllegalArgumentException("READY_VERSION_TOLERANCE must be >= 0");
        }
        this.readyVersionTolerance = readyVersionTolerance;
        this.workerId = workerId == null ? "" : workerId.trim();
        this.nodeHost = nodeHost == null ? "" : nodeHost.trim();
        this.consulEnabled = consulEnabled;
        this.consulHost = consulHost;
        this.consulPort = consulPort;
        this.advertiseHost = advertiseHost;
        this.advertisePort = advertisePort;
        String fallbackSnapshotHost = advertiseHost == null || advertiseHost.isBlank()
                ? "localhost" : advertiseHost.trim();
        this.snapshotAdvertiseHost = snapshotAdvertiseHost == null || snapshotAdvertiseHost.isBlank()
                ? fallbackSnapshotHost : snapshotAdvertiseHost.trim();
        if (snapshotAdvertisePort < 1 || snapshotAdvertisePort > 65_535) {
            throw new IllegalArgumentException("SNAPSHOT_ADVERTISE_PORT must be between 1 and 65535");
        }
        this.snapshotAdvertisePort = snapshotAdvertisePort;
    }

    public String snapshotBaseUrl() {
        return "http://" + snapshotAdvertiseHost + ":" + snapshotAdvertisePort;
    }

    public static Set<String> parseRoles(String raw) {
        Set<String> roles = new LinkedHashSet<>();
        if (raw != null) {
            for (String part : raw.split(",")) {
                String role = part.trim().toLowerCase(Locale.ROOT);
                if (role.isEmpty()) continue;
                if (!KNOWN_ROLES.contains(role)) {
                    throw new IllegalArgumentException("Unknown role '" + role + "'. Valid roles: " + KNOWN_ROLES);
                }
                roles.add(role);
            }
        }
        return roles;
    }
}
