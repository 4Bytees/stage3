package com.fourbytees.devops.it;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Live cluster integration test executed ONLY under Maven profile {@code -P integration-tests}
 * via {@code maven-failsafe-plugin}:
 * <pre>
 * mvn verify -P integration-tests \
 *   -Dcluster.nodes=http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 \
 *   -Dcluster.gateway=http://localhost:7000
 * </pre>
 */
class ClusterSmokeIT {
    @Test
    void runsEndToEndClusterSmokeVerification() throws Exception {
        String nodes = System.getProperty("cluster.nodes",
                "http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004");
        String gateway = System.getProperty("cluster.gateway", "http://localhost:7000");
        String defaultSeed = java.nio.file.Files.isRegularFile(java.nio.file.Path.of("seed/book_ids.txt"))
                ? "seed/book_ids.txt" : "../../seed/book_ids.txt";
        String seedFile = System.getProperty("cluster.seedFile", defaultSeed);

        List<String> args = new ArrayList<>();
        args.add("--nodes");
        args.add(nodes);
        args.add("--seed-file");
        args.add(seedFile);
        if (!gateway.isBlank()) {
            args.add("--gateway-url");
            args.add(gateway);
        }
        assertEquals(0, E2eSmokeCommand.run(args.toArray(new String[0])));
    }
}
