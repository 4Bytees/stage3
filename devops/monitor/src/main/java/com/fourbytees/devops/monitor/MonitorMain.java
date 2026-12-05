package com.fourbytees.devops.monitor;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Executable CLI entrypoint for {@code devops-monitor}:
 * {@code task-matrix}, {@code cluster-watch}, and {@code resource-sampler}.
 */
public final class MonitorMain {
    private MonitorMain() {}

    public static void main(String[] args) {
        int code = dispatch(args);
        if (code != 0) {
            System.exit(code);
        }
    }

    public static int dispatch(String[] args) {
        if (args.length == 0 || "--help".equals(args[0]) || "-h".equals(args[0])) {
            printUsage();
            return args.length == 0 ? 2 : 0;
        }
        String subcommand = args[0];
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        try {
            return switch (subcommand) {
                case "task-matrix" -> TaskMatrixCommand.run(rest);
                case "cluster-watch" -> ClusterWatchCommand.run(rest);
                case "resource-sampler" -> runResourceSampler(rest);
                default -> {
                    System.err.println("Unknown monitor command: " + subcommand);
                    printUsage();
                    yield 2;
                }
            };
        } catch (Exception e) {
            System.err.println("ERROR: " + e.getMessage());
            return 1;
        }
    }

    private static int runResourceSampler(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of());
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-monitor.jar resource-sampler [options]");
            System.out.println("Options:");
            System.out.println("  --containers <c1,c2,...>          Local Docker container names to sample");
            System.out.println("  --remote-docker-urls <u1,u2,...>  Optional remote Docker Engine HTTP URLs (e.g. http://host:2375)");
            System.out.println("  --design <design-a|design-b>      Design label recorded in resources CSV (default: unknown)");
            System.out.println("  --scaling-configuration <cfg>     Scaling config label (default: unspecified)");
            System.out.println("  --phase <name>                    Phase label (default: manual)");
            System.out.println("  --host-label <label>              Optional physical host label (writes resources-<label>.csv)");
            System.out.println("  --duration-seconds <int>          Sampling duration in seconds (default: 15)");
            System.out.println("  --interval-ms <long>              Poll interval in ms (default: 1000)");
            System.out.println("  --run-id <id>                     Run identifier (default: UTC timestamp)");
            System.out.println("  --runs-dir <path>                 Output root directory (default: results/runs)");
            return 0;
        }
        List<String> containers = parser.getCsvList("containers", "");
        List<String> remotes = parser.getCsvList("remote-docker-urls", "");
        if (containers.isEmpty() && remotes.isEmpty()) {
            throw new IllegalArgumentException(
                    "Provide --containers name1,name2 and/or --remote-docker-urls http://host:2375");
        }
        String design = parser.get("design", "unknown");
        String scaling = parser.get("scaling-configuration", "unspecified");
        String phase = parser.get("phase", "manual");
        String hostLabel = parser.get("host-label", "");
        int durationSeconds = parser.getInt("duration-seconds", 15);
        long intervalMs = parser.getLong("interval-ms", 1000L);
        String runId = parser.get("run-id", RunArtifacts.newRunId());
        Path runsRoot = Path.of(parser.get("runs-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));

        try (ResourceSampler sampler = new ResourceSampler(
                containers, remotes, runId, design, scaling, intervalMs, hostLabel)) {
            sampler.setPhase(phase);
            sampler.start();
            Thread.sleep(durationSeconds * 1000L);
            sampler.stop();
            Path outDir = RunArtifacts.runDir(runsRoot, runId);
            Path outFile = outDir.resolve(ResourceSampler.outputFileName(hostLabel));
            List<java.util.Map<String, Object>> rows = sampler.samples().stream().map(ResourceSample::toRow).toList();
            RunArtifacts.writeCsv(outFile, ResourceSample.CSV_COLUMNS, rows);
            System.out.println("Wrote " + rows.size() + " resource samples to " + outFile);
        }
        return 0;
    }

    private static void printUsage() {
        System.out.println("Usage: java -jar devops-monitor.jar <command> [options]");
        System.out.println("Commands:");
        System.out.println("  task-matrix       Query /internal/ledger/matrix and render ASCII/CSV matrix");
        System.out.println("  cluster-watch     Poll /ready, /whoami, and /internal/diagnostics/cluster");
        System.out.println("  resource-sampler  Collect concurrent CPU/mem/network samples to results/runs/<run_id>/resources[-<host>].csv");
    }
}
