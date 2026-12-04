package com.fourbytees.devops.automation;

import com.fourbytees.devops.automation.report.ReportGeneratorCommand;

import java.util.Arrays;

/**
 * Executable CLI entrypoint for {@code devops-automation}:
 * {@code corpus-server}, {@code seed}, {@code benchmark}, {@code chaos}, and {@code report}.
 */
public final class AutomationMain {
    private AutomationMain() {}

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
        String command = args[0];
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        try {
            return switch (command) {
                case "corpus-server" -> CorpusServerCommand.run(rest);
                case "seed" -> SeedCommand.run(rest);
                case "benchmark" -> BenchmarkCommand.run(rest);
                case "chaos" -> ChaosCommand.run(rest);
                case "report" -> ReportGeneratorCommand.run(rest);
                default -> {
                    System.err.println("Unknown automation command: " + command);
                    printUsage();
                    yield 2;
                }
            };
        } catch (Exception e) {
            System.err.println("ERROR: " + e.getMessage());
            return 1;
        }
    }

    private static void printUsage() {
        System.out.println("Usage: java -jar devops-automation.jar <command> [options]");
        System.out.println("Commands:");
        System.out.println("  corpus-server  Start deterministic Gutenberg-compatible HTTP corpus server");
        System.out.println("  seed           Seed book IDs from a file round-robin across crawl workers");
        System.out.println("  benchmark      Run growth-tier, fixed-batch incremental, freshness & sustained search benchmarks");
        System.out.println("  chaos          Run parallel 1/2/3-node chaos experiment with separated availability & integrity reports");
        System.out.println("  report         Validate paired runs and generate 300-DPI PNG charts + LaTeX tables");
    }
}
