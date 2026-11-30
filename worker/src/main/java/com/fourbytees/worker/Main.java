package com.fourbytees.worker;

import com.fourbytees.common.coord.hz.HazelcastCoordination;
import com.fourbytees.common.coord.hz.HazelcastNode;
import com.fourbytees.common.coord.hz.HazelcastSettings;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.common.node.NodeIdentity;
import com.fourbytees.ingestion.source.GutenbergDownloader;
import com.fourbytees.worker.config.WorkerConfig;
import com.hazelcast.core.HazelcastInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        NodeIdentity identity = NodeIdentity.fromEnv();
        System.setProperty("NODE_ID", identity.nodeId());
        Logger log = LoggerFactory.getLogger(Main.class);

        WorkerConfig config = new WorkerConfig();
        log.info("Starting worker nodeId={} host={} pid={} roles={}", identity.nodeId(), identity.hostname(),
                identity.pid(), config.initialRoles);

        HazelcastInstance hazelcast = HazelcastNode.start(HazelcastSettings.fromEnv(identity.nodeId()));
        HazelcastCoordination coordination = new HazelcastCoordination(hazelcast);
        JmsSupplier jms = new JmsSupplier(config.activeMqUrl);

        WorkerApp app = new WorkerApp(config, identity, coordination, hazelcast, jms, new GutenbergDownloader());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down worker {}", identity.nodeId());
            try {
                app.stop();
            } finally {
                hazelcast.shutdown();
            }
        }, "worker-shutdown"));
        app.start();
    }
}
