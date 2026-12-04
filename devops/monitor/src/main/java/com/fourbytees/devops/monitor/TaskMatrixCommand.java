package com.fourbytees.devops.monitor;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Queries {@code /internal/ledger/matrix} and {@code /internal/ledger} from any cluster worker
 * and prints an ASCII matrix and/or CSV evidence with task/request IDs.
 */
public final class TaskMatrixCommand {
    private TaskMatrixCommand() {}

    @SuppressWarnings("unchecked")
    public static int run(String[] args) throws Exception {
        ArgParser parser = ArgParser.parse(args, Set.of("csv", "include-entries"));
        if (parser.isHelpRequested()) {
            System.out.println("Usage: java -jar devops-monitor.jar task-matrix --worker-url <http://host:port> [options]");
            System.out.println("Options:");
            System.out.println("  --worker-url <url>   Worker base URL exposing /internal/ledger/matrix");
            System.out.println("  --csv                Print matrix in CSV format instead of ASCII table");
            System.out.println("  --output <path>      Optional path to write CSV matrix file");
            System.out.println("  --include-entries    Also print recent /internal/ledger entries as JSON");
            return 0;
        }
        String workerUrl = parser.has("worker-url")
                ? parser.require("worker-url")
                : (parser.positionals().isEmpty() ? null : parser.positionals().get(0));
        if (workerUrl == null || workerUrl.isBlank()) {
            throw new IllegalArgumentException("Usage: task-matrix --worker-url <http://host:port> [--csv] [--output <file>]");
        }
        String base = DevopsHttp.stripTrailingSlash(workerUrl);
        DevopsHttp http = new DevopsHttp();
        DevopsHttp.Response matrixResp = http.get(base + "/internal/ledger/matrix", Duration.ofSeconds(10));
        if (!matrixResp.is2xx() || matrixResp.bodyAsMap() == null) {
            throw new IllegalStateException("Failed to fetch /internal/ledger/matrix: HTTP "
                    + matrixResp.status() + " " + matrixResp.error());
        }
        Map<String, Object> data = matrixResp.bodyAsMap();
        List<String> types = toStringList(data.get("types"));
        List<String> nodes = toStringList(data.get("nodes"));
        Map<String, Object> matrix = (Map<String, Object>) data.getOrDefault("matrix", Map.of());
        int total = data.get("total") instanceof Number n ? n.intValue() : 0;

        String formatted = formatMatrix(nodes, types, matrix, total, parser.flag("csv"));
        System.out.println(formatted);

        if (parser.has("output")) {
            Path out = Path.of(parser.require("output"));
            List<String> cols = new ArrayList<>();
            cols.add("node");
            cols.addAll(types);
            cols.add("total");
            List<Map<String, Object>> csvRows = new ArrayList<>();
            for (String node : nodes) {
                Map<String, Object> counts = (Map<String, Object>) matrix.getOrDefault(node, Map.of());
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("node", node);
                int rowTotal = 0;
                for (String t : types) {
                    int c = counts.get(t) instanceof Number n ? n.intValue() : 0;
                    row.put(t, c);
                    rowTotal += c;
                }
                row.put("total", rowTotal);
                csvRows.add(row);
            }
            RunArtifacts.writeCsv(out, cols, csvRows);
        }

        if (parser.flag("include-entries")) {
            DevopsHttp.Response ledgerResp = http.get(base + "/internal/ledger?limit=50", Duration.ofSeconds(10));
            if (ledgerResp.is2xx() && ledgerResp.bodyAsMap() != null) {
                System.out.println("\nRecent ledger entries:");
                System.out.println(RunArtifacts.gson().toJson(ledgerResp.bodyAsMap().get("entries")));
            }
        }
        return 0;
    }

    @SuppressWarnings("unchecked")
    public static String formatMatrix(List<String> nodes, List<String> types, Map<String, Object> matrix,
                                      int total, boolean asCsv) {
        List<List<String>> rows = new ArrayList<>();
        List<String> header = new ArrayList<>();
        header.add("node");
        header.addAll(types);
        header.add("total");
        rows.add(header);

        for (String node : nodes) {
            Map<String, Object> counts = (Map<String, Object>) matrix.getOrDefault(node, Map.of());
            List<String> row = new ArrayList<>();
            row.add(node);
            int sum = 0;
            for (String type : types) {
                int count = counts.get(type) instanceof Number n ? n.intValue() : 0;
                row.add(String.valueOf(count));
                sum += count;
            }
            row.add(String.valueOf(sum));
            rows.add(row);
        }

        StringBuilder sb = new StringBuilder();
        if (asCsv) {
            for (List<String> row : rows) {
                sb.append(RunArtifacts.joinCsvRow(row)).append('\n');
            }
            return sb.toString().trim();
        }
        int colCount = header.size();
        int[] widths = new int[colCount];
        for (List<String> row : rows) {
            for (int c = 0; c < colCount; c++) {
                widths[c] = Math.max(widths[c], row.get(c).length());
            }
        }
        for (int r = 0; r < rows.size(); r++) {
            List<String> row = rows.get(r);
            for (int c = 0; c < colCount; c++) {
                if (c > 0) sb.append("  ");
                sb.append(padRight(row.get(c), widths[c]));
            }
            sb.append('\n');
            if (r == 0) {
                for (int c = 0; c < colCount; c++) {
                    if (c > 0) sb.append("  ");
                    sb.append("-".repeat(widths[c]));
                }
                sb.append('\n');
            }
        }
        sb.append('\n').append(total).append(" tasks recorded");
        return sb.toString();
    }

    private static List<String> toStringList(Object obj) {
        if (!(obj instanceof List<?> list)) return List.of();
        return list.stream().map(String::valueOf).toList();
    }

    private static String padRight(String s, int width) {
        return s.length() >= width ? s : s + " ".repeat(width - s.length());
    }
}
