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
            if (paramsA.containsKey("search_queries") && paramsB.containsKey("search_queries")) {
                Object qA = normalizeParam(paramsA.get("search_queries"));
                Object qB = normalizeParam(paramsB.get("search_queries"));
                if (!Objects.equals(qA, qB)) {
                    issues.add(new PairingIssue(scaling,
                            "Parameter mismatch on 'search_queries': design-a=" + qA + " vs design-b=" + qB));
                }
            }
            validateExpectedQueryEquivalence(scaling,
                    asMap(designA.get("expected_query_results")),
                    asMap(designB.get("expected_query_results")),
                    issues);
        }
        return issues;
    }

    private record QueryExpectation(long total, List<Long> bookIds) {}

    private static void validateExpectedQueryEquivalence(String scaling,
                                                         Map<String, Object> eqA,
                                                         Map<String, Object> eqB,
                                                         List<PairingIssue> issues) {
        if (eqA == null || eqB == null) {
            return;
        }
        Map<String, QueryExpectation> mapA = extractQueryExpectations(eqA);
        Map<String, QueryExpectation> mapB = extractQueryExpectations(eqB);
        if (mapA.isEmpty() && mapB.isEmpty()) {
            return;
        }
        if (!mapA.keySet().equals(mapB.keySet())) {
            issues.add(new PairingIssue(scaling,
                    "Equivalence query set mismatch: design-a=" + mapA.keySet() + " vs design-b=" + mapB.keySet()));
        }
        for (Map.Entry<String, QueryExpectation> entry : mapA.entrySet()) {
            String term = entry.getKey();
            QueryExpectation a = entry.getValue();
            QueryExpectation b = mapB.get(term);
            if (b == null) continue;
            if (a.total() != b.total() || !Objects.equals(a.bookIds(), b.bookIds())) {
                issues.add(new PairingIssue(scaling,
                        "Search equivalence mismatch for query '" + term + "': design-a(total=" + a.total()
                                + ", ids=" + a.bookIds().size() + ") vs design-b(total=" + b.total()
                                + ", ids=" + b.bookIds().size() + ")"));
            }
        }
    }

    private static Map<String, QueryExpectation> extractQueryExpectations(Map<String, Object> doc) {
        Map<String, QueryExpectation> result = new LinkedHashMap<>();
        if (!(doc.get("queries") instanceof List<?> list)) {
            return result;
        }
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> m)) continue;
            Object qObj = m.get("query");
            if (qObj == null) continue;
            String term = String.valueOf(qObj);
            long total = m.get("total") instanceof Number n ? n.longValue() : 0L;
            List<Long> ids = new ArrayList<>();
            if (m.get("book_ids") instanceof List<?> idList) {
                for (Object id : idList) {
                    if (id instanceof Number n) {
                        ids.add(n.longValue());
                    }
                }
            }
            ids.sort(Long::compareTo);
            result.put(term, new QueryExpectation(total, ids));
        }
        return result;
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
