package com.fourbytees.devops.monitor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Lightweight typed CLI argument parser supporting {@code --key value}, {@code --key=value},
 * boolean switches, and positional arguments.
 */
public final class ArgParser {
    private final Map<String, String> options;
    private final List<String> positionals;
    private final boolean helpRequested;

    private ArgParser(Map<String, String> options, List<String> positionals, boolean helpRequested) {
        this.options = options;
        this.positionals = positionals;
        this.helpRequested = helpRequested;
    }

    public static ArgParser parse(String[] args, Set<String> booleanFlags) {
        if (args != null) {
            for (String token : args) {
                if ("--help".equals(token) || "-h".equals(token)) {
                    return new ArgParser(Map.of(), List.of(), true);
                }
            }
        }
        Map<String, String> opts = new LinkedHashMap<>();
        List<String> pos = new ArrayList<>();
        if (args != null) {
            for (int i = 0; i < args.length; i++) {
                String token = args[i];
                if (token.startsWith("--")) {
                    String raw = token.substring(2);
                    int eq = raw.indexOf('=');
                    if (eq >= 0) {
                        opts.put(raw.substring(0, eq), raw.substring(eq + 1));
                    } else if (booleanFlags.contains(raw)) {
                        opts.put(raw, "true");
                    } else if (i + 1 < args.length) {
                        opts.put(raw, args[++i]);
                    } else {
                        throw new IllegalArgumentException("Missing value for option --" + raw);
                    }
                } else {
                    pos.add(token);
                }
            }
        }
        return new ArgParser(opts, pos, false);
    }

    public boolean isHelpRequested() {
        return helpRequested;
    }

    public boolean has(String key) {
        return options.containsKey(key);
    }

    public boolean flag(String key) {
        return "true".equalsIgnoreCase(options.getOrDefault(key, "false"));
    }

    public String get(String key, String defaultValue) {
        return options.getOrDefault(key, defaultValue);
    }

    public String require(String key) {
        String value = options.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Required option --" + key + " is missing");
        }
        return value.trim();
    }

    public int getInt(String key, int defaultValue) {
        String raw = options.get(key);
        if (raw == null || raw.isBlank()) return defaultValue;
        return Integer.parseInt(raw.trim());
    }

    public long getLong(String key, long defaultValue) {
        String raw = options.get(key);
        if (raw == null || raw.isBlank()) return defaultValue;
        return Long.parseLong(raw.trim());
    }

    public double getDouble(String key, double defaultValue) {
        String raw = options.get(key);
        if (raw == null || raw.isBlank()) return defaultValue;
        return Double.parseDouble(raw.trim());
    }

    public List<String> getCsvList(String key, String defaultValue) {
        String raw = get(key, defaultValue);
        if (raw == null || raw.isBlank()) return List.of();
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public List<Integer> getIntList(String key, String defaultValue) {
        return getCsvList(key, defaultValue).stream().map(Integer::parseInt).toList();
    }

    public List<String> positionals() {
        return positionals;
    }
}
