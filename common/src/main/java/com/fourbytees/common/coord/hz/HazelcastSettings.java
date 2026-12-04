package com.fourbytees.common.coord.hz;

import com.fourbytees.common.config.Env;

import java.util.ArrayList;
import java.util.List;

public record HazelcastSettings(
        String clusterName,
        String instanceName,
        int port,
        boolean portAutoIncrement,
        List<String> members,
        String join,
        String networkInterface,
        String publicAddress,
        int backupCount,
        int heartbeatSeconds,
        int maxNoHeartbeatSeconds,
        int cpMemberCount,
        int ledgerMaxEntries) {

    public HazelcastSettings {
        if (backupCount < 0 || backupCount > 6) {
            throw new IllegalArgumentException("HZ_BACKUP_COUNT must be between 0 and 6, got: " + backupCount);
        }
        if (cpMemberCount < 0 || (cpMemberCount > 0 && (cpMemberCount < 3 || cpMemberCount % 2 == 0))) {
            throw new IllegalArgumentException("HZ_CP_MEMBER_COUNT must be 0 or an odd integer >= 3");
        }
    }

    public static HazelcastSettings fromEnv(String nodeId) {
        List<String> members = new ArrayList<>();
        String raw = Env.get("HZ_MEMBERS", "");
        for (String part : raw.split(",")) {
            if (!part.isBlank()) {
                members.add(part.trim());
            }
        }
        return new HazelcastSettings(
                Env.get("HZ_CLUSTER_NAME", "stage3"),
                nodeId,
                Env.getInt("HZ_PORT", 5701),
                Env.getBool("HZ_PORT_AUTO_INCREMENT", false),
                members,
                Env.get("HZ_JOIN", "tcp"),
                Env.get("HZ_INTERFACE", ""),
                Env.get("HZ_PUBLIC_ADDRESS", ""),
                Env.getInt("HZ_BACKUP_COUNT", 1),
                Env.getInt("HZ_HEARTBEAT_SECONDS", 2),
                Env.getInt("HZ_MAX_NO_HEARTBEAT_SECONDS", 15),
                Env.getInt("HZ_CP_MEMBER_COUNT", 0),
                Env.getInt("LEDGER_MAX_ENTRIES", 20000));
    }
}
