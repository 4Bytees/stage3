package com.fourbytees.devops.it;

import java.util.Arrays;

/**
 * Executable CLI entrypoint for {@code devops-integration-test}:
 * {@code e2e-smoke}, {@code verify-workers-roles}, and {@code verify-discovery}.
 */
public final class IntegrationTestMain {
    private IntegrationTestMain() {}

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
                case "e2e-smoke" -> E2eSmokeCommand.run(rest);
                case "verify-workers-roles" -> VerifyWorkersAndRolesCommand.run(rest);
                case "verify-discovery" -> VerifyDiscoveryLifecycleCommand.run(rest);
                default -> {
                    System.err.println("Unknown integration-test command: " + command);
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
        System.out.println("Usage: java -jar devops-integration-test.jar <command> [options]");
        System.out.println("Commands:");
        System.out.println("  e2e-smoke             Run full cluster smoke test (whoami, seed, index, search, ready, ledger)");
        System.out.println("  verify-workers-roles  Verify worker attribution headers and in-place live role reassignment");
        System.out.println("  verify-discovery      Monitor Consul passing instances and Nginx gateway routing lifecycle");
    }
}
