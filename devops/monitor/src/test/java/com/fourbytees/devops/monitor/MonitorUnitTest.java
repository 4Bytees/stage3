package com.fourbytees.devops.monitor;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MonitorUnitTest {
    @TempDir
    Path tempDir;

    @Test
    void parsesDockerSizesIoAndStatsJsonCleanly() {
        assertEquals(512.0 * 1024.0 * 1024.0, ResourceSampler.parseSizeBytes("512MiB"), 1.0);
        assertEquals(1.5 * 1000.0 * 1000.0, ResourceSampler.parseSizeBytes("1.5MB"), 1.0);
        double[] io = ResourceSampler.parseIoPair("12.5kB / 2MiB");
        assertEquals(12_500.0, io[0], 1.0);
        assertEquals(2.0 * 1024.0 * 1024.0, io[1], 1.0);

        String json = "{\"Name\":\"stage3-w1\",\"CPUPerc\":\"42.75%\",\"MemUsage\":\"256MiB / 1GiB\",\"NetIO\":\"10kB / 20kB\",\"BlockIO\":\"1MB / 2MB\"}";
        ResourceSample sample = ResourceSampler.parseDockerStatsJsonLine(
                json, "run-1", "design-b", "3n", "search_c8", "localhost");
        assertNotNull(sample);
        assertEquals("stage3-w1", sample.container());
        assertEquals("search_c8", sample.phase());
        assertEquals(42.75, sample.cpuPercent(), 0.01);
        assertEquals(256.0, sample.memWorkingSetMiB(), 0.01);
        assertEquals(10_000.0, sample.netInBytes(), 1.0);
        assertEquals(20_000.0, sample.netOutBytes(), 1.0);
    }

    @Test
    void formatsTaskMatrixAsAsciiAndCsv() {
        Map<String, Object> matrix = Map.of(
                "w1", Map.of("crawl", 5, "index", 4),
                "w2", Map.of("search", 12)
        );
        String ascii = TaskMatrixCommand.formatMatrix(List.of("w1", "w2"), List.of("crawl", "index", "search"),
                matrix, 21, false);
        assertTrue(ascii.contains("w1"));
        assertTrue(ascii.contains("21 tasks recorded"));

        String csv = TaskMatrixCommand.formatMatrix(List.of("w1", "w2"), List.of("crawl", "index", "search"),
                matrix, 21, true);
        assertTrue(csv.contains("node,crawl,index,search,total"));
        assertTrue(csv.contains("w1,5,4,0,9"));
        assertTrue(csv.contains("w2,0,0,12,12"));
    }

    @Test
    void csvRoundTripAndArgParserAndBase26WorkReliably() throws Exception {
        assertEquals("a", RunArtifacts.base26Slug(1));
        assertEquals("z", RunArtifacts.base26Slug(26));
        assertEquals("aa", RunArtifacts.base26Slug(27));

        Path csvPath = tempDir.resolve("sample.csv");
        RunArtifacts.writeCsv(csvPath, List.of("id", "note"), List.of(
                Map.of("id", 1, "note", "plain"),
                Map.of("id", 2, "note", "has, comma and \"quotes\"")
        ));
        List<Map<String, String>> readBack = RunArtifacts.readCsv(csvPath);
        assertEquals(2, readBack.size());
        assertEquals("has, comma and \"quotes\"", readBack.get(1).get("note"));

        ArgParser parsed = ArgParser.parse(
                new String[] {"--design", "design-b", "--duration-seconds=60", "--csv", "pos1"}, Set.of("csv"));
        assertEquals("design-b", parsed.require("design"));
        assertEquals(60, parsed.getInt("duration-seconds", 15));
        assertTrue(parsed.flag("csv"));
        assertEquals(List.of("pos1"), parsed.positionals());

        assertTrue(ArgParser.parse(new String[] {"--help"}, Set.of()).isHelpRequested());
        assertTrue(ArgParser.parse(new String[] {"-h"}, Set.of()).isHelpRequested());
        assertTrue(ArgParser.parse(new String[] {"--worker-url", "--help"}, Set.of()).isHelpRequested());
    }

    @Test
    void everyMonitorSubcommandAcceptsHelpAndShortHelpCleanly() {
        for (String cmd : List.of("task-matrix", "cluster-watch", "resource-sampler")) {
            assertEquals(0, MonitorMain.dispatch(new String[] {cmd, "--help"}), cmd + " --help");
            assertEquals(0, MonitorMain.dispatch(new String[] {cmd, "-h"}), cmd + " -h");
        }
    }

    @Test
    void resourceSamplerHostLabelFormatsOutputFileNameAndRecordsNetworkColumns() {
        assertEquals("resources.csv", ResourceSampler.outputFileName(null));
        assertEquals("resources.csv", ResourceSampler.outputFileName(""));
        assertEquals("resources.csv", ResourceSampler.outputFileName("   "));
        assertEquals("resources-node2.csv", ResourceSampler.outputFileName("node2"));
        assertEquals("resources-node_3_lab.csv", ResourceSampler.outputFileName("node 3/lab"));

        ResourceSampler defaultSampler = new ResourceSampler(List.of(), List.of(), "r1", "design-a", "4n", 1000L);
        assertEquals("localhost", defaultSampler.hostLabel());
        ResourceSampler labeledSampler = new ResourceSampler(List.of(), List.of(), "r1", "design-a", "4n", 1000L, "node2");
        assertEquals("node2", labeledSampler.hostLabel());

        assertTrue(ResourceSample.CSV_COLUMNS.containsAll(
                List.of("host", "container", "cpu_percent", "mem_working_set_mib", "net_in_bytes", "net_out_bytes")));

        String json = "{\"Name\":\"design-a-worker-1\",\"CPUPerc\":\"19.5%\",\"MemUsage\":\"384MiB / 2GiB\",\"NetIO\":\"1.5MB / 2.5MB\",\"BlockIO\":\"0B / 0B\"}";
        ResourceSample sample = ResourceSampler.parseDockerStatsJsonLine(
                json, "r1", "design-a", "4n", "search_c8", "node2");
        assertNotNull(sample);
        assertEquals("node2", sample.host());
        assertEquals(1_500_000.0, sample.netInBytes(), 1.0);
        assertEquals(2_500_000.0, sample.netOutBytes(), 1.0);
    }
}
