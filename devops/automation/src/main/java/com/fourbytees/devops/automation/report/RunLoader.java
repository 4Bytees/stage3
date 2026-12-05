package com.fourbytees.devops.automation.report;

import com.fourbytees.devops.monitor.RunArtifacts;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Loads raw experiment artifacts from {@code results/runs/<run_id>/} and supplies
 * ephemeral in-memory mock datasets for {@code --mock-sample} pipeline validation.
 */
public final class RunLoader {
    public record LoadedRun(
            String runId,
            Map<String, Object> benchmark,
            Map<String, Object> matrix,
            Map<String, Object> chaos,
            Map<String, Object> discovery
    ) {}

    private RunLoader() {}

    public static List<LoadedRun> loadRuns(Path inputDir) throws IOException {
        List<LoadedRun> runs = new ArrayList<>();
        if (inputDir == null || !Files.isDirectory(inputDir)) {
            return runs;
        }
        List<Path> dirs;
        try (Stream<Path> stream = Files.list(inputDir)) {
            dirs = stream.filter(Files::isDirectory).sorted(Comparator.comparing(p -> p.getFileName().toString())).toList();
        }
        for (Path runDir : dirs) {
            String runId = runDir.getFileName().toString();
            Map<String, Object> benchmark = RunArtifacts.readJsonMap(runDir.resolve("benchmark.json"));
            Map<String, Object> matrix = RunArtifacts.readJsonMap(runDir.resolve("worker-matrix.json"));
            Map<String, Object> chaos = RunArtifacts.readJsonMap(runDir.resolve("chaos.json"));
            Map<String, Object> discovery = RunArtifacts.readJsonMap(runDir.resolve("discovery-lifecycle.json"));
            Map<String, Object> expectedQueries = RunArtifacts.readJsonMap(runDir.resolve("expected_query_results.json"));

            if (benchmark != null) {
                benchmark = new LinkedHashMap<>(benchmark);
                benchmark.put("resource_samples", loadMergedResourceSamples(runDir, asMapList(benchmark.get("resource_samples"))));
                if (expectedQueries != null && !benchmark.containsKey("expected_query_results")) {
                    benchmark.put("expected_query_results", expectedQueries);
                }
            }
            if (chaos != null) {
                chaos = new LinkedHashMap<>(chaos);
                chaos.put("resource_samples", loadMergedResourceSamples(runDir, asMapList(chaos.get("resource_samples"))));
            }
            if (benchmark != null || matrix != null || chaos != null || discovery != null) {
                runs.add(new LoadedRun(runId, benchmark, matrix, chaos, discovery));
            }
        }
        return runs;
    }

    /**
     * Merges embedded {@code resource_samples} with all {@code resources.csv} and {@code resources-*.csv}
     * files present in {@code runDir}, deduplicating by {@code (timestamp, host, container, phase)}.
     * This supports multi-host lab collection where each physical PC runs {@code devops-monitor.jar resource-sampler}
     * with {@code --host-label nodeN} without opening Docker TCP {@code :2375}.
     */
    public static List<Map<String, Object>> loadMergedResourceSamples(Path runDir,
                                                                      List<Map<String, Object>> existingSamples)
            throws IOException {
        List<Map<String, Object>> merged = new ArrayList<>();
        Set<String> seenKeys = new LinkedHashSet<>();

        if (existingSamples != null) {
            for (Map<String, Object> row : existingSamples) {
                if (row == null) continue;
                String key = sampleKey(row);
                if (seenKeys.add(key)) {
                    merged.add(row);
                }
            }
        }

        if (runDir == null || !Files.isDirectory(runDir)) {
            return merged;
        }

        List<Path> csvFiles;
        try (Stream<Path> stream = Files.list(runDir)) {
            csvFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(p -> isResourceCsv(p.getFileName().toString()))
                    .sorted(Comparator
                            .comparing((Path p) -> !"resources.csv".equals(p.getFileName().toString()))
                            .thenComparing(p -> p.getFileName().toString()))
                    .toList();
        }

        for (Path csvFile : csvFiles) {
            for (Map<String, String> rawRow : RunArtifacts.readCsv(csvFile)) {
                Map<String, Object> typed = convertResourceCsvRow(rawRow);
                String key = sampleKey(typed);
                if (seenKeys.add(key)) {
                    merged.add(typed);
                }
            }
        }
        return merged;
    }

    private static boolean isResourceCsv(String fileName) {
        return "resources.csv".equals(fileName)
                || (fileName.startsWith("resources-") && fileName.endsWith(".csv"));
    }

    private static Map<String, Object> convertResourceCsvRow(Map<String, String> raw) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("timestamp", raw.getOrDefault("timestamp", ""));
        row.put("run_id", raw.getOrDefault("run_id", ""));
        row.put("design", raw.getOrDefault("design", ""));
        row.put("scaling_configuration", raw.getOrDefault("scaling_configuration", ""));
        row.put("phase", raw.getOrDefault("phase", ""));
        row.put("host", raw.getOrDefault("host", ""));
        row.put("container", raw.getOrDefault("container", ""));
        row.put("cpu_percent", parseDoubleOrZero(raw.get("cpu_percent")));
        row.put("mem_working_set_mib", parseDoubleOrZero(raw.get("mem_working_set_mib")));
        row.put("net_in_bytes", parseDoubleOrZero(raw.get("net_in_bytes")));
        row.put("net_out_bytes", parseDoubleOrZero(raw.get("net_out_bytes")));
        row.put("block_read_bytes", parseDoubleOrZero(raw.get("block_read_bytes")));
        row.put("block_write_bytes", parseDoubleOrZero(raw.get("block_write_bytes")));
        row.put("error", raw.getOrDefault("error", ""));
        return row;
    }

    private static String sampleKey(Map<String, Object> row) {
        return String.valueOf(row.getOrDefault("timestamp", "")) + '\t'
                + String.valueOf(row.getOrDefault("host", "")) + '\t'
                + String.valueOf(row.getOrDefault("container", "")) + '\t'
                + String.valueOf(row.getOrDefault("phase", ""));
    }

    private static double parseDoubleOrZero(String raw) {
        if (raw == null || raw.isBlank()) return 0.0;
        try {
            return Double.parseDouble(raw.trim());
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asMapList(Object obj) {
        if (!(obj instanceof List<?> list)) return List.of();
        List<Map<String, Object>> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (item instanceof Map<?, ?> m) {
                out.add((Map<String, Object>) m);
            }
        }
        return out;
    }

    public static List<LoadedRun> mockRuns() {
        Map<String, Object> sharedParams = Map.of(
                "batch_sizes", List.of(25, 100, 250, 500),
                "incremental_batch_size", 20,
                "words_per_book", 400,
                "concurrency", List.of(1, 8, 16),
                "duration_seconds", 60,
                "warmup_seconds", 10,
                "repetitions", 3
        );

        Map<String, Object> benchA = new LinkedHashMap<>();
        benchA.put("run_id", "mock-a-2n");
        benchA.put("design", "design-a");
        benchA.put("scaling_configuration", "baseline-2n");
        benchA.put("parameters", sharedParams);
        benchA.put("ingestion_and_indexing", List.of(
                Map.of("cumulative_books", 25, "ingestion_docs_per_second", 28.0, "index_docs_per_second", 24.0, "real_postings_per_second", 5400.0, "index_size_mb", 0.6),
                Map.of("cumulative_books", 500, "ingestion_docs_per_second", 24.0, "index_docs_per_second", 18.5, "real_postings_per_second", 4120.0, "index_size_mb", 11.4)
        ));
        benchA.put("fixed_batch_incremental_indexing", List.of(
                Map.of("index_size_before_books", 25, "batch_books", 20, "index_elapsed_seconds", 0.85, "index_docs_per_second", 23.5, "real_postings_per_second", 5250.0),
                Map.of("index_size_before_books", 120, "batch_books", 20, "index_elapsed_seconds", 0.96, "index_docs_per_second", 20.8, "real_postings_per_second", 4640.0),
                Map.of("index_size_before_books", 290, "batch_books", 20, "index_elapsed_seconds", 1.12, "index_docs_per_second", 17.9, "real_postings_per_second", 3980.0),
                Map.of("index_size_before_books", 560, "batch_books", 20, "index_elapsed_seconds", 1.28, "index_docs_per_second", 15.6, "real_postings_per_second", 3490.0)
        ));
        benchA.put("freshness", List.of(
                Map.of("found", true, "freshness_ms", 420.0),
                Map.of("found", true, "freshness_ms", 460.0)
        ));
        benchA.put("search_load", List.of(
                Map.of("repetition", 1, "concurrency", 1, "requests_per_second", 34.0, "mean_ms", 24.0, "p95_ms", 38.0),
                Map.of("repetition", 1, "concurrency", 8, "requests_per_second", 122.0, "mean_ms", 58.0, "p95_ms", 96.0),
                Map.of("repetition", 1, "concurrency", 16, "requests_per_second", 148.0, "mean_ms", 98.0, "p95_ms", 168.0)
        ));
        benchA.put("search_aggregated", List.of(
                Map.of("concurrency", 1, "repetitions", 3, "rps_mean", 34.0, "rps_ci95", 1.2, "mean_ms", 24.0, "p95_ms_mean", 38.0, "p95_ms_ci95", 2.1),
                Map.of("concurrency", 8, "repetitions", 3, "rps_mean", 122.0, "rps_ci95", 4.5, "mean_ms", 58.0, "p95_ms_mean", 96.0, "p95_ms_ci95", 5.4),
                Map.of("concurrency", 16, "repetitions", 3, "rps_mean", 148.0, "rps_ci95", 6.1, "mean_ms", 98.0, "p95_ms_mean", 168.0, "p95_ms_ci95", 9.2)
        ));
        benchA.put("resource_samples", List.of(
                Map.of("scaling_configuration", "baseline-2n", "container", "node1-worker", "cpu_percent", 38.5, "mem_working_set_mib", 480.0),
                Map.of("scaling_configuration", "baseline-2n", "container", "node2-worker", "cpu_percent", 42.0, "mem_working_set_mib", 510.0)
        ));

        Map<String, Object> benchB = new LinkedHashMap<>();
        benchB.put("run_id", "mock-b-2n");
        benchB.put("design", "design-b");
        benchB.put("scaling_configuration", "baseline-2n");
        benchB.put("parameters", sharedParams);
        benchB.put("ingestion_and_indexing", List.of(
                Map.of("cumulative_books", 25, "ingestion_docs_per_second", 31.0, "index_docs_per_second", 29.0, "real_postings_per_second", 6480.0, "index_size_mb", 1.9),
                Map.of("cumulative_books", 500, "ingestion_docs_per_second", 29.5, "index_docs_per_second", 27.2, "real_postings_per_second", 6090.0, "index_size_mb", 38.2)
        ));
        benchB.put("fixed_batch_incremental_indexing", List.of(
                Map.of("index_size_before_books", 25, "batch_books", 20, "index_elapsed_seconds", 0.68, "index_docs_per_second", 29.4, "real_postings_per_second", 6580.0),
                Map.of("index_size_before_books", 120, "batch_books", 20, "index_elapsed_seconds", 0.71, "index_docs_per_second", 28.2, "real_postings_per_second", 6300.0),
                Map.of("index_size_before_books", 290, "batch_books", 20, "index_elapsed_seconds", 0.74, "index_docs_per_second", 27.0, "real_postings_per_second", 6040.0),
                Map.of("index_size_before_books", 560, "batch_books", 20, "index_elapsed_seconds", 0.77, "index_docs_per_second", 26.0, "real_postings_per_second", 5810.0)
        ));
        benchB.put("freshness", List.of(
                Map.of("found", true, "freshness_ms", 42.0),
                Map.of("found", true, "freshness_ms", 48.0)
        ));
        benchB.put("search_load", List.of(
                Map.of("repetition", 1, "concurrency", 1, "requests_per_second", 48.0, "mean_ms", 17.0, "p95_ms", 29.0),
                Map.of("repetition", 1, "concurrency", 8, "requests_per_second", 185.0, "mean_ms", 38.0, "p95_ms", 64.0),
                Map.of("repetition", 1, "concurrency", 16, "requests_per_second", 232.0, "mean_ms", 62.0, "p95_ms", 112.0)
        ));
        benchB.put("search_aggregated", List.of(
                Map.of("concurrency", 1, "repetitions", 3, "rps_mean", 48.0, "rps_ci95", 1.8, "mean_ms", 17.0, "p95_ms_mean", 29.0, "p95_ms_ci95", 1.9),
                Map.of("concurrency", 8, "repetitions", 3, "rps_mean", 185.0, "rps_ci95", 5.2, "mean_ms", 38.0, "p95_ms_mean", 64.0, "p95_ms_ci95", 4.1),
                Map.of("concurrency", 16, "repetitions", 3, "rps_mean", 232.0, "rps_ci95", 7.4, "mean_ms", 62.0, "p95_ms_mean", 112.0, "p95_ms_ci95", 6.5)
        ));
        benchB.put("resource_samples", List.of(
                Map.of("scaling_configuration", "baseline-2n", "container", "node1-worker", "cpu_percent", 49.0, "mem_working_set_mib", 640.0),
                Map.of("scaling_configuration", "baseline-2n", "container", "node2-worker", "cpu_percent", 51.5, "mem_working_set_mib", 675.0)
        ));

        Map<String, Object> matrix = Map.of("operations", List.of(
                Map.of("task", "ingest", "worker_id", "worker-node1", "node_host", "node1", "request_id", "req-1", "task_id", "task-1", "http_status", 200),
                Map.of("task", "index", "worker_id", "worker-node2", "node_host", "node2", "request_id", "req-2", "task_id", "task-2", "http_status", 200),
                Map.of("task", "search", "worker_id", "worker-node3", "node_host", "node3", "request_id", "req-3", "task_id", "", "http_status", 200)
        ));

        Map<String, Object> chaos = new LinkedHashMap<>();
        chaos.put("run_id", "mock-b-2n");
        chaos.put("design", "design-b");
        chaos.put("scaling_configuration", "baseline-2n");
        chaos.put("containers", List.of("worker-node2"));
        chaos.put("stopped_nodes", 1);
        chaos.put("availability", List.of(
                Map.of("phase", "warmup", "http_200", 40, "http_5xx_or_timeout", 0, "ingest_errors", 0, "index_errors", 0),
                Map.of("phase", "unavailable_window", "http_200", 34, "http_5xx_or_timeout", 6, "ingest_errors", 1, "index_errors", 1),
                Map.of("phase", "recovery", "http_200", 40, "http_5xx_or_timeout", 0, "ingest_errors", 0, "index_errors", 0)
        ));
        chaos.put("observations", List.of(
                Map.of("timestamp", "2025-11-01T10:00:00Z", "phase", "warmup", "operation", "search", "http_status", 200, "latency_ms", 25.0),
                Map.of("timestamp", "2025-11-01T10:00:05Z", "phase", "warmup", "operation", "search", "http_status", 200, "latency_ms", 27.0),
                Map.of("timestamp", "2025-11-01T10:00:10Z", "phase", "unavailable_window", "operation", "search", "http_status", 503, "latency_ms", 95.0),
                Map.of("timestamp", "2025-11-01T10:00:15Z", "phase", "unavailable_window", "operation", "search", "http_status", 200, "latency_ms", 42.0),
                Map.of("timestamp", "2025-11-01T10:00:20Z", "phase", "recovery", "operation", "search", "http_status", 200, "latency_ms", 28.0)
        ));
        chaos.put("integrity", List.of(
                Map.of("book_id", 200000, "ingested", true, "indexed", true, "found_after_recovery", true,
                        "in_flight_or_pending", false, "confirmed_lost", false, "duplicate_result_ids", false)
        ));

        return List.of(
                new LoadedRun("mock-a-2n", benchA, matrix, null, null),
                new LoadedRun("mock-b-2n", benchB, null, chaos, null)
        );
    }
}
