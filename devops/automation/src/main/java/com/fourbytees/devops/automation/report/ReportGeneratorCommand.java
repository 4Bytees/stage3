package com.fourbytees.devops.automation.report;

import com.fourbytees.devops.monitor.ArgParser;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

/**
 * Pure-Java report artifact generator reading {@code results/runs/} (or ephemeral {@code --mock-sample}
 * fixtures), validating paired comparisons, and emitting 300-DPI PNG charts + LaTeX tables.
 */
public final class ReportGeneratorCommand {
    public static final Path DEFAULT_OUTPUT_DIR = Path.of("report", "generated");

    private ReportGeneratorCommand() {}

    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of("mock-sample", "strict-pairing"));
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-automation.jar report [options]");
            System.out.println("Options:");
            System.out.println("  --input-dir <path>    Directory containing raw run folders (default: results/runs)");
            System.out.println("  --output-dir <path>   Output directory for PNG charts & LaTeX tables (default: report/generated)");
            System.out.println("  --strict-pairing      Fail if Design A and Design B parameters are not strictly paired");
            System.out.println("  --mock-sample         Run offline pipeline validation with ephemeral in-memory mock data");
            return 0;
        }
        Path inputDir = Path.of(parser.get("input-dir", RunArtifacts.DEFAULT_RUNS_ROOT.toString()));
        Path outputDir = Path.of(parser.get("output-dir", DEFAULT_OUTPUT_DIR.toString()));
        boolean mockSample = parser.flag("mock-sample");
        boolean strictPairing = parser.flag("strict-pairing");

        List<RunLoader.LoadedRun> runs = mockSample ? RunLoader.mockRuns() : RunLoader.loadRuns(inputDir);
        List<PairedRunValidator.PairingIssue> issues = PairedRunValidator.validate(runs);
        if (!issues.isEmpty()) {
            for (PairedRunValidator.PairingIssue issue : issues) {
                System.err.println("PAIRING WARNING [" + issue.scalingConfiguration() + "]: " + issue.message());
            }
            if (strictPairing) {
                throw new IllegalStateException("Strict paired comparison validation failed with " + issues.size() + " issue(s)");
            }
        }

        ChartRenderer.renderAll(runs, outputDir);
        LatexTableWriter.writeAll(runs, outputDir);
        System.out.printf("Generated 5 PNG figures (300 DPI) and 4 LaTeX tables in %s from %s%n",
                outputDir.toAbsolutePath(),
                mockSample ? "ephemeral mock sample" : runs.size() + " run(s)");
        return 0;
    }
}
