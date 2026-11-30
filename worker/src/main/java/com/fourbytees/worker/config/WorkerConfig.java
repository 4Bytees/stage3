package com.fourbytees.worker.config;

import com.fourbytees.common.config.Env;

import java.util.LinkedHashSet;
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

    public WorkerConfig() {
        this(Env.getInt("PORT", 7000), parseRoles(Env.get("ROLES", "crawl,index,search")),
                Env.get("INDEX_BACKEND", "local-sqlite"), Env.get("DOCUMENT_STORE", "hazelcast"),
                Env.get("DATALAKE_PATH", "./data/datalake"), Env.get("ACTIVEMQ_URL", "tcp://localhost:61616"),
                Env.getLong("CRAWL_LEASE_MS", 120_000), Env.getInt("CRAWL_MAX_ATTEMPTS", 3),
                Env.getBool("TRACE_SEARCH", false), Env.getBool("READY_STRICT", true));
    }

    public WorkerConfig(int port, Set<String> initialRoles, String indexBackend, String documentStore,
                        String datalakePath, String activeMqUrl, long crawlLeaseMs, int crawlMaxAttempts,
                        boolean traceSearch, boolean strictReady) {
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
    }

    public static Set<String> parseRoles(String raw) {
        Set<String> roles = new LinkedHashSet<>();
        if (raw != null) {
            for (String part : raw.split(",")) {
                String role = part.trim().toLowerCase();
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
