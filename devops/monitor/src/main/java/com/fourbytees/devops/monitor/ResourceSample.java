package com.fourbytees.devops.monitor;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One point-in-time CPU, memory, network, and block I/O telemetry sample for a container or node.
 */
public record ResourceSample(
        String timestamp,
        String runId,
        String design,
        String scalingConfiguration,
        String phase,
        String host,
        String container,
        double cpuPercent,
        double memWorkingSetMiB,
        double netInBytes,
        double netOutBytes,
        double blockReadBytes,
        double blockWriteBytes,
        String error
) {
    public static final List<String> CSV_COLUMNS = List.of(
            "timestamp", "run_id", "design", "scaling_configuration", "phase",
            "host", "container", "cpu_percent", "mem_working_set_mib",
            "net_in_bytes", "net_out_bytes", "block_read_bytes", "block_write_bytes", "error"
    );

    public Map<String, Object> toRow() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("timestamp", timestamp);
        row.put("run_id", runId);
        row.put("design", design);
        row.put("scaling_configuration", scalingConfiguration);
        row.put("phase", phase);
        row.put("host", host);
        row.put("container", container);
        row.put("cpu_percent", round3(cpuPercent));
        row.put("mem_working_set_mib", round3(memWorkingSetMiB));
        row.put("net_in_bytes", round2(netInBytes));
        row.put("net_out_bytes", round2(netOutBytes));
        row.put("block_read_bytes", round2(blockReadBytes));
        row.put("block_write_bytes", round2(blockWriteBytes));
        row.put("error", error == null ? "" : error);
        return row;
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static double round3(double value) {
        return Math.round(value * 1000.0) / 1000.0;
    }
}
