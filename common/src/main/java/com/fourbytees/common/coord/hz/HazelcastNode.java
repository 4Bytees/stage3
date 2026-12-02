package com.fourbytees.common.coord.hz;

import com.fourbytees.common.constants.SystemConstants;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.cluster.MembershipListener;
import com.hazelcast.config.Config;
import com.hazelcast.config.EvictionPolicy;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MaxSizePolicy;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class HazelcastNode {
    private static final Logger log = LoggerFactory.getLogger(HazelcastNode.class);

    private HazelcastNode() {}

    public static Config buildConfig(HazelcastSettings s) {
        Config config = new Config();
        config.setClusterName(s.clusterName());
        config.setInstanceName(s.instanceName());

        config.setProperty("hazelcast.logging.type", "slf4j");
        config.setProperty("hazelcast.heartbeat.interval.seconds", String.valueOf(s.heartbeatSeconds()));
        config.setProperty("hazelcast.max.no.heartbeat.seconds", String.valueOf(s.maxNoHeartbeatSeconds()));
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.phone.home.enabled", "false");

        config.getMemberAttributeConfig().setAttribute("nodeId", s.instanceName());

        NetworkConfig network = config.getNetworkConfig();
        network.setPort(s.port());
        network.setPortAutoIncrement(s.portAutoIncrement());
        if (!s.publicAddress().isBlank()) {
            network.setPublicAddress(s.publicAddress());
        }
        if (!s.networkInterface().isBlank()) {
            network.getInterfaces().setEnabled(true).addInterface(s.networkInterface());
        }

        JoinConfig join = network.getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        if ("multicast".equalsIgnoreCase(s.join())) {
            join.getTcpIpConfig().setEnabled(false);
            join.getMulticastConfig().setEnabled(true);
        } else {
            join.getMulticastConfig().setEnabled(false);
            join.getTcpIpConfig().setEnabled(true);
            for (String member : s.members()) {
                join.getTcpIpConfig().addMember(member);
            }
        }

        MapConfig defaults = config.getMapConfig("default");
        defaults.setBackupCount(s.backupCount());

        MapConfig ledger = config.getMapConfig(SystemConstants.MAP_TASK_LEDGER);
        ledger.setBackupCount(s.backupCount());
        ledger.getEvictionConfig()
                .setEvictionPolicy(EvictionPolicy.LRU)
                .setMaxSizePolicy(MaxSizePolicy.PER_NODE)
                .setSize(s.ledgerMaxEntries());

        if (s.cpMemberCount() > 0) {
            config.getCPSubsystemConfig().setCPMemberCount(s.cpMemberCount());
            config.getCPSubsystemConfig().setGroupSize(s.cpMemberCount());
        }
        return config;
    }

    public static HazelcastInstance start(HazelcastSettings settings) {
        log.info("Starting embedded Hazelcast member: cluster={} port={} members={} backups={} cp={}",
                settings.clusterName(), settings.port(), settings.members(), settings.backupCount(),
                settings.cpMemberCount());
        HazelcastInstance instance = Hazelcast.newHazelcastInstance(buildConfig(settings));
        instance.getCluster().addMembershipListener(new MembershipListener() {
            @Override
            public void memberAdded(MembershipEvent event) {
                log.info("CLUSTER member JOINED: nodeId={} address={} (cluster size now {})",
                        event.getMember().getAttribute("nodeId"), event.getMember().getAddress(),
                        event.getMembers().size());
            }

            @Override
            public void memberRemoved(MembershipEvent event) {
                log.warn("CLUSTER member LEFT: nodeId={} address={} (cluster size now {})",
                        event.getMember().getAttribute("nodeId"), event.getMember().getAddress(),
                        event.getMembers().size());
            }
        });
        log.info("CLUSTER joined: size={} members={}", instance.getCluster().getMembers().size(),
                instance.getCluster().getMembers());
        return instance;
    }
}
