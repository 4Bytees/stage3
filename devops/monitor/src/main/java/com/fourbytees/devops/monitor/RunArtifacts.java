package com.fourbytees.devops.monitor;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Shared artifact persistence, canonical {@code results/runs/<run_id>/} resolution,
 * UTC timestamps, deterministic base-26 slugs, and RFC-4180 CSV/JSON I/O.
 */
public final class RunArtifacts {
    public static final Path DEFAULT_RUNS_ROOT = Path.of("results", "runs");
    private static final DateTimeFormatter RUN_ID_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final Gson PRETTY_GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

    private RunArtifacts() {}

    public static Gson gson() {
        return PRETTY_GSON;
    }

    public static String utcNow() {
        return Instant.now().toString();
    }

    public static String newRunId() {
        return RUN_ID_FMT.format(Instant.now()) + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }

    public static Path runDir(Path runsRoot, String runId) throws IOException {
        Path root = runsRoot != null ? runsRoot : DEFAULT_RUNS_ROOT;
        Path dir = root.resolve(runId);
        Files.createDirectories(dir);
        return dir;
    }

    public static String base26Slug(int number) {
        if (number <= 0) {
            throw new IllegalArgumentException("Book ID must be positive: " + number);
        }
        StringBuilder sb = new StringBuilder();
        int n = number;
        while (n > 0) {
            int rem = (n - 1) % 26;
            sb.append((char) ('a' + rem));
            n = (n - 1) / 26;
        }
        return sb.reverse().toString();
    }

    public static void writeJson(Path path, Object data) throws IOException {
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        Files.writeString(path, PRETTY_GSON.toJson(data) + "\n", StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> readJsonMap(Path path) throws IOException {
        if (!Files.isRegularFile(path)) {
            return null;
        }
        String content = Files.readString(path, StandardCharsets.UTF_8);
        return PRETTY_GSON.fromJson(content, Map.class);
    }

    public static void writeCsv(Path path, List<String> columns, List<Map<String, Object>> rows) throws IOException {
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write(joinCsvRow(columns));
            writer.write('\n');
            for (Map<String, Object> row : rows) {
                List<String> values = new ArrayList<>(columns.size());
                for (String col : columns) {
                    Object val = row.get(col);
                    values.add(val == null ? "" : String.valueOf(val));
                }
                writer.write(joinCsvRow(values));
                writer.write('\n');
            }
        }
    }

    public static List<Map<String, String>> readCsv(Path path) throws IOException {
        if (!Files.isRegularFile(path)) {
            return List.of();
        }
        List<Map<String, String>> rows = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String headerLine = reader.readLine();
            if (headerLine == null || headerLine.isBlank()) {
                return List.of();
            }
            if (headerLine.startsWith("\uFEFF")) {
                headerLine = headerLine.substring(1);
            }
            List<String> headers = parseCsvLine(headerLine);
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) continue;
                List<String> cells = parseCsvLine(line);
                Map<String, String> row = new LinkedHashMap<>();
                for (int i = 0; i < headers.size(); i++) {
                    row.put(headers.get(i), i < cells.size() ? cells.get(i) : "");
                }
                rows.add(row);
            }
        }
        return rows;
    }

    static String joinCsvRow(List<String> fields) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append(escapeCsvField(fields.get(i)));
        }
        return sb.toString();
    }

    static String escapeCsvField(String raw) {
        if (raw == null) return "";
        boolean needsQuotes = raw.contains(",") || raw.contains("\"") || raw.contains("\n") || raw.contains("\r");
        if (!needsQuotes) return raw;
        return "\"" + raw.replace("\"", "\"\"") + "\"";
    }

    static List<String> parseCsvLine(String line) {
        List<String> cells = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                        current.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    current.append(c);
                }
            } else if (c == '"') {
                inQuotes = true;
            } else if (c == ',') {
                cells.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        cells.add(current.toString());
        return cells;
    }
}
