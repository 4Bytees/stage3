package com.fourbytees.devops.automation.report;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Validates paired experimental comparisons between Design A and Design B for each scaling configuration,
 * flagging mismatched tiers, incremental batch sizes, corpus lengths, durations, or concurrency sets.
 */
public final class PairedRunValidator {
    public record PairingIssue(String scalingConfiguration, String message) {}

    private static final List<String> COMPARED_KEYS = List.of(
            "batch_sizes", "incremental_batch_size", "words_per_book", "concurrency", "duration_seconds"
    );

    private PairedRunValidator() {}

    @SuppressWarnings("unchecked")
    public static List<PairingIssue> validate(List<RunLoader.LoadedRun> runs) {
        Map<String, Map<String, Map<String, Object>>> byScalingAndDesign = new LinkedHashMap<>();
        for (RunLoader.LoadedRun run : runs) {
            if (run.benchmark() == null) continue;
            String design = String.valueOf(run.benchmark().getOrDefault("design", "unknown"));
            String scaling = String.valueOf(run.benchmark().getOrDefault("scaling_configuration", "unspecified"));
            byScalingAndDesign
                    .computeIfAbsent(scaling, k -> new LinkedHashMap<>())
                    .put(design, run.benchmark());
        }

        List<PairingIssue> issues = new ArrayList<>();
        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : byScalingAndDesign.entrySet()) {
            String scaling = entry.getKey();
            Map<String, Object> designA = entry.getValue().get("design-a");
            Map<String, Object> designB = entry.getValue().get("design-b");
            if (designA == null || designB == null) {
                issues.add(new PairingIssue(scaling, "Missing paired counterpart: present designs=" + entry.getValue().keySet()));
                continue;
            }
            Map<String, Object> paramsA = asMap(designA.get("parameters"));
            Map<String, Object> paramsB = asMap(designB.get("parameters"));
            if (paramsA == null || paramsB == null) {
                issues.add(new PairingIssue(scaling, "Missing 'parameters' block required for paired validation"));
                continue;
            }
            for (String key : COMPARED_KEYS) {
                Object valA = normalizeParam(paramsA.get(key));
                Object valB = normalizeParam(paramsB.get(key));
                if (!Objects.equals(valA, valB)) {
                    issues.add(new PairingIssue(scaling,
                            "Parameter mismatch on '" + key + "': design-a=" + valA + " vs design-b=" + valB));
                }
            }
        }
        return issues;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object obj) {
        return obj instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    private static Object normalizeParam(Object val) {
        if (val instanceof Number n) return n.longValue();
        if (val instanceof List<?> list) {
            return list.stream().map(PairedRunValidator::normalizeParam).toList();
        }
        return val;
    }
}
