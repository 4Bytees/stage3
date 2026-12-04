package com.fourbytees.devops.automation;

import com.fourbytees.devops.automation.report.PairedRunValidator;
import com.fourbytees.devops.automation.report.ReportGeneratorCommand;
import com.fourbytees.devops.automation.report.RunLoader;
import com.fourbytees.devops.monitor.DevopsHttp;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AutomationUnitTest {
    @TempDir
    Path tempDir;

    @Test
    void computesPercentilesStdDevAndStudentTCi95Accurately() {
        List<Double> values = List.of(10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0);
        assertEquals(50.0, StatsCalculator.percentile(values, 0.50), 0.001);
        assertEquals(100.0, StatsCalculator.percentile(values, 0.95), 0.001);
        assertEquals(55.0, StatsCalculator.mean(values), 0.001);
        assertEquals(30.2765, StatsCalculator.sampleStdDev(values), 0.001);

        // 3 repetitions: [100, 110, 120] -> mean=110, s=10, df=2 -> t=4.303 -> ci95 = 4.303 * 10 / sqrt(3) = 24.843
        List<Double> reps = List.of(100.0, 110.0, 120.0);
        assertEquals(110.0, StatsCalculator.mean(reps), 0.001);
        assertEquals(10.0, StatsCalculator.sampleStdDev(reps), 0.001);
        assertEquals(24.843, StatsCalculator.ci95HalfWidth(reps), 0.01);
    }

    @Test
    void deterministicCorpusProducesRealisticRealPostingsAndServesOverHttp() throws Exception {
        DeterministicCorpusGenerator gen = new DeterministicCorpusGenerator(400, 2_000, 42L);
        String book1a = gen.generateBook(101);
        String book1b = gen.generateBook(101);
        assertEquals(book1a, book1b, "corpus must be strictly deterministic");
        assertTrue(book1a.contains("*** START OF THE PROJECT GUTENBERG EBOOK ***"));
        assertTrue(book1a.contains("commonterm"));
        assertTrue(book1a.contains(DeterministicCorpusGenerator.uniqueTermFor(101)));
        int realPostings = gen.realPostingsCount(101);
        assertTrue(realPostings > 100, "realistic 400-word book must yield >100 unique postings, got " + realPostings);

        HttpServer server = CorpusServerCommand.startServer("127.0.0.1", 0, gen);
        try {
            DevopsHttp http = new DevopsHttp();
            int port = server.getAddress().getPort();
            DevopsHttp.Response direct = http.get("http://127.0.0.1:" + port + "/101", Duration.ofSeconds(5));
            assertEquals(200, direct.status());
            assertEquals(book1a, direct.rawBody());

            DevopsHttp.Response gutenbergPath = http.get(
                    "http://127.0.0.1:" + port + "/cache/epub/101/pg101.txt", Duration.ofSeconds(5));
            assertEquals(200, gutenbergPath.status());
            assertEquals(book1a, gutenbergPath.rawBody());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void pairedValidatorDetectsParameterMismatchesAndAcceptsPairedMockRuns() {
        List<RunLoader.LoadedRun> matched = RunLoader.mockRuns();
        assertTrue(PairedRunValidator.validate(matched).isEmpty(), "mock sample runs should be validly paired");

        Map<String, Object> mismatchedB = new LinkedHashMap<>(matched.get(1).benchmark());
        mismatchedB.put("parameters", Map.of(
                "batch_sizes", List.of(25, 100),
                "incremental_batch_size", 20,
                "words_per_book", 400,
                "concurrency", List.of(1, 8, 16),
                "duration_seconds", 30
        ));
        List<RunLoader.LoadedRun> broken = List.of(
                matched.get(0),
                new RunLoader.LoadedRun("bad-b", mismatchedB, null, null, null)
        );
        List<PairedRunValidator.PairingIssue> issues = PairedRunValidator.validate(broken);
        assertFalse(issues.isEmpty());
        assertTrue(issues.stream().anyMatch(i -> i.message().contains("batch_sizes")));
        assertTrue(issues.stream().anyMatch(i -> i.message().contains("duration_seconds")));
    }

    @Test
    void pureJavaReportGeneratorEmitsFivePngsAndFourLatexTablesInTempDir() throws Exception {
        Path outDir = tempDir.resolve("generated");
        int code = ReportGeneratorCommand.run(new String[] {
                "--mock-sample", "--strict-pairing", "--output-dir", outDir.toString()
        });
        assertEquals(0, code);

        List<String> expectedPngs = List.of(
                "fig_scaling_throughput_latency.png",
                "fig_indexing_and_freshness.png",
                "fig_incremental_indexing_cost.png",
                "fig_resource_footprint.png",
                "fig_chaos_timeline.png"
        );
        for (String png : expectedPngs) {
            Path file = outDir.resolve(png);
            assertTrue(Files.isRegularFile(file), "missing chart " + png);
            byte[] bytes = Files.readAllBytes(file);
            assertTrue(bytes.length > 5_000, "chart PNG looks unexpectedly small: " + png);
            // PNG magic bytes: 0x89 0x50 0x4E 0x47
            assertEquals((byte) 0x89, bytes[0]);
            assertEquals((byte) 'P', bytes[1]);
            assertEquals((byte) 'N', bytes[2]);
            assertEquals((byte) 'G', bytes[3]);
        }

        List<String> expectedTables = List.of(
                "table_node_task_matrix.tex",
                "table_benchmark_comparison.tex",
                "table_incremental_indexing.tex",
                "table_chaos_integrity.tex"
        );
        for (String tex : expectedTables) {
            Path file = outDir.resolve(tex);
            assertTrue(Files.isRegularFile(file), "missing LaTeX table " + tex);
            String content = Files.readString(file, StandardCharsets.UTF_8);
            assertTrue(content.contains("\\begin{table}"));
            assertTrue(content.contains("\\end{table}"));
        }
        String incTable = Files.readString(outDir.resolve("table_incremental_indexing.tex"), StandardCharsets.UTF_8);
        assertTrue(incTable.contains("Design A"));
        assertTrue(incTable.contains("Design B"));
    }

    @Test
    void chaosAvailabilitySummarySeparatesSearchIngestAndIndexErrorsByPhase() {
        List<Map<String, Object>> obs = List.of(
                Map.of("phase", "warmup", "operation", "search", "http_status", 200, "latency_ms", 12.0),
                Map.of("phase", "unavailable_window", "operation", "search", "http_status", 503, "latency_ms", 80.0),
                Map.of("phase", "unavailable_window", "operation", "ingest", "http_status", 503, "latency_ms", 40.0),
                Map.of("phase", "unavailable_window", "operation", "index", "http_status", 500, "latency_ms", 50.0),
                Map.of("phase", "recovery", "operation", "search", "http_status", 200, "latency_ms", 18.0)
        );
        List<Map<String, Object>> summary = ChaosCommand.summarizeAvailability(
                "run-c", "design-b", "3n", 2, obs, 20.0, 25.0);
        assertEquals(3, summary.size());
        Map<String, Object> unavail = summary.get(1);
        assertEquals("unavailable_window", unavail.get("phase"));
        assertEquals(2, unavail.get("stopped_nodes"));
        assertEquals(1, unavail.get("declared_tolerance_nodes"));
        assertEquals(Boolean.TRUE, unavail.get("limit_test"));
        assertEquals(1L, unavail.get("http_5xx_or_timeout"));
        assertEquals(1L, unavail.get("ingest_errors"));
        assertEquals(1L, unavail.get("index_errors"));
    }

    @Test
    void chaosLatexTableLabelsLimitTestsAndEveryAutomationSubcommandSupportsHelp() throws Exception {
        for (String cmd : List.of("corpus-server", "seed", "benchmark", "chaos", "report")) {
            assertEquals(0, AutomationMain.dispatch(new String[] {cmd, "--help"}), cmd + " --help");
            assertEquals(0, AutomationMain.dispatch(new String[] {cmd, "-h"}), cmd + " -h");
        }

        Map<String, Object> limitChaos = new LinkedHashMap<>();
        limitChaos.put("run_id", "limit-run");
        limitChaos.put("design", "design-b");
        limitChaos.put("stopped_nodes", 2);
        limitChaos.put("declared_tolerance_nodes", 1);
        limitChaos.put("limit_test", true);
        limitChaos.put("availability", List.of(
                Map.of("phase", "warmup", "http_200", 10, "http_5xx_or_timeout", 0),
                Map.of("phase", "unavailable_window", "http_200", 0, "http_5xx_or_timeout", 10),
                Map.of("phase", "recovery", "http_200", 10, "http_5xx_or_timeout", 0)
        ));
        limitChaos.put("integrity", List.of());

        Path outDir = tempDir.resolve("limit-tex");
        com.fourbytees.devops.automation.report.LatexTableWriter.writeAll(
                List.of(new RunLoader.LoadedRun("limit-run", null, null, limitChaos, null)), outDir);
        String tex = Files.readString(outDir.resolve("table_chaos_integrity.tex"), StandardCharsets.UTF_8);
        assertTrue(tex.contains("2 (limit test)"), tex);
    }
}
