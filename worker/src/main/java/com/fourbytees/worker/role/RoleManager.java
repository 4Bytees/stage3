package com.fourbytees.worker.role;

import com.fourbytees.common.role.Role;
import com.fourbytees.common.spi.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public class RoleManager {
    private static final Logger log = LoggerFactory.getLogger(RoleManager.class);

    private final String nodeId;
    private final Map<String, Role> roles = new LinkedHashMap<>();
    private final KeyValueStore<String, String> assignments;

    public RoleManager(String nodeId, KeyValueStore<String, String> assignments) {
        this.nodeId = nodeId;
        this.assignments = assignments;
    }

    public synchronized void register(Role role) {
        roles.put(role.name(), role);
    }

    public void watchAssignments() {
        assignments.addChangeListener((key, value) -> {
            if (nodeId.equals(key) && value != null) {
                try {
                    Set<String> wanted = parse(value);
                    if (!wanted.equals(activeRoles())) {
                        log.info("Role assignment for this node changed to {}", wanted);
                        apply(wanted);
                    }
                } catch (RuntimeException e) {
                    log.warn("Ignoring invalid role assignment '{}': {}", value, e.getMessage());
                }
            }
        });
    }

    public Set<String> setRoles(Set<String> wanted) {
        Set<String> result = apply(wanted);
        assignments.put(nodeId, String.join(",", result));
        return result;
    }

    public void assignTo(String targetNodeId, Set<String> wanted) {
        validate(wanted);
        if (nodeId.equals(targetNodeId)) {
            setRoles(wanted);
        } else {
            assignments.put(targetNodeId, String.join(",", new TreeSet<>(wanted)));
        }
    }

    private synchronized Set<String> apply(Set<String> wanted) {
        validate(wanted);
        for (Map.Entry<String, Role> entry : roles.entrySet()) {
            if (!wanted.contains(entry.getKey()) && entry.getValue().isRunning()) {
                log.info("Stopping role {}", entry.getKey());
                entry.getValue().stop();
            }
        }
        for (Map.Entry<String, Role> entry : roles.entrySet()) {
            if (wanted.contains(entry.getKey()) && !entry.getValue().isRunning()) {
                log.info("Starting role {}", entry.getKey());
                entry.getValue().start();
            }
        }
        return activeRoles();
    }

    private void validate(Set<String> wanted) {
        for (String role : wanted) {
            if (!roles.containsKey(role)) {
                throw new IllegalArgumentException("Unknown role '" + role + "'. Valid roles: " + roles.keySet());
            }
        }
    }

    public synchronized Set<String> activeRoles() {
        Set<String> active = new LinkedHashSet<>();
        for (Map.Entry<String, Role> entry : roles.entrySet()) {
            if (entry.getValue().isRunning()) active.add(entry.getKey());
        }
        return active;
    }

    public synchronized boolean isActive(String role) {
        Role r = roles.get(role);
        return r != null && r.isRunning();
    }

    public synchronized Role role(String name) {
        return roles.get(name);
    }

    public synchronized Map<String, Map<String, Object>> statuses() {
        Map<String, Map<String, Object>> out = new LinkedHashMap<>();
        for (Map.Entry<String, Role> entry : roles.entrySet()) {
            out.put(entry.getKey(), entry.getValue().status());
        }
        return out;
    }

    public synchronized void stopAll() {
        for (Role role : roles.values()) {
            if (role.isRunning()) role.stop();
        }
    }

    public static Set<String> parse(String csv) {
        Set<String> out = new LinkedHashSet<>();
        for (String part : csv.split(",")) {
            String role = part.trim().toLowerCase(Locale.ROOT);
            if (!role.isEmpty()) out.add(role);
        }
        return out;
    }
}
