package com.fourbytees.devops.monitor;

import com.google.gson.Gson;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Concurrent resource telemetry sampler capturing CPU, resident memory, network I/O, and block I/O
 * across active experiment phases ({@code ingestion}, {@code indexing}, {@code search}, {@code chaos}).
 * Supports both local Docker containers (workers, Consul, Nginx, ActiveMQ) and optional remote Docker
 * Engine HTTP endpoints ({@code http://host:2375}).
 */
public final class ResourceSampler implements AutoCloseable {
    private static final Pattern SIZE_PATTERN =
            Pattern.compile("\\s*([0-9]+(?:\\.[0-9]+)?)\\s*([kmgt]?i?b)?", Pattern.CASE_INSENSITIVE);
    private static final Gson GSON = new Gson();

    private final List<String> localContainers;
    private final List<String> remoteDockerUrls;
    private final String runId;
    private final String design;
    private final String scalingConfiguration;
    private final long intervalMs;
    private final String hostLabel;
    private final DevopsHttp http = new DevopsHttp(Duration.ofSeconds(3));

    private final AtomicReference<String> currentPhase = new AtomicReference<>("idle");
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<ResourceSample> samples = Collections.synchronizedList(new ArrayList<>());
    private Thread thread;

    public ResourceSampler(List<String> localContainers, List<String> remoteDockerUrls,
                           String runId, String design, String scalingConfiguration, long intervalMs) {
        this(localContainers, remoteDockerUrls, runId, design, scalingConfiguration, intervalMs, null);
    }

    public ResourceSampler(List<String> localContainers, List<String> remoteDockerUrls,
                           String runId, String design, String scalingConfiguration, long intervalMs,
                           String hostLabel) {
        this.localContainers = localContainers != null ? List.copyOf(localContainers) : List.of();
        this.remoteDockerUrls = remoteDockerUrls != null ? List.copyOf(remoteDockerUrls) : List.of();
        this.runId = runId;
        this.design = design;
        this.scalingConfiguration = scalingConfiguration;
        this.intervalMs = Math.max(250L, intervalMs);
        this.hostLabel = (hostLabel == null || hostLabel.isBlank()) ? "localhost" : hostLabel.trim();
    }

    public String hostLabel() {
        return hostLabel;
    }

    public static String outputFileName(String hostLabel) {
        if (hostLabel == null || hostLabel.isBlank()) {
            return "resources.csv";
        }
        String sanitized = hostLabel.trim().replaceAll("[^A-Za-z0-9._-]+", "_");
        if (sanitized.isBlank() || ".".equals(sanitized) || "..".equals(sanitized)) {
            return "resources.csv";
        }
        return "resources-" + sanitized + ".csv";
    }

    public void setPhase(String phase) {
        this.currentPhase.set(phase == null || phase.isBlank() ? "idle" : phase);
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        if (localContainers.isEmpty() && remoteDockerUrls.isEmpty()) return;
        thread = new Thread(this::pollLoop, "resource-sampler");
        thread.setDaemon(true);
        thread.start();
    }

    public synchronized void stop() {
        running.set(false);
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(5_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            thread = null;
        }
    }

    @Override
    public void close() {
        stop();
    }

    public List<ResourceSample> samples() {
        synchronized (samples) {
            return new ArrayList<>(samples);
        }
    }

    private void pollLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            String phase = currentPhase.get();
            if (!localContainers.isEmpty()) {
                sampleLocalDocker(phase);
            }
            for (String remoteUrl : remoteDockerUrls) {
                sampleRemoteDocker(remoteUrl, phase);
            }
            try {
                Thread.sleep(intervalMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void sampleLocalDocker(String phase) {
        List<String> cmd = new ArrayList<>();
        cmd.add("docker");
        cmd.add("stats");
        cmd.add("--no-stream");
        cmd.add("--format");
        cmd.add("{{json .}}");
        cmd.addAll(localContainers);
        try {
            Process proc = new ProcessBuilder(cmd).redirectErrorStream(false).start();
            List<String> lines = new ArrayList<>();
            try (BufferedReader br = new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (!line.isBlank()) lines.add(line);
                }
            }
            boolean exited = proc.waitFor(10, TimeUnit.SECONDS);
            if (!exited) {
                proc.destroyForcibly();
                samples.add(errorSample(phase, hostLabel, "", "docker stats timed out"));
                return;
            }
            if (proc.exitValue() != 0) {
                String err = new String(proc.getErrorStream().readAllBytes(), StandardCharsets.UTF_8).trim();
                samples.add(errorSample(phase, hostLabel, "", err.isEmpty() ? "docker stats failed" : err));
                return;
            }
            for (String line : lines) {
                ResourceSample parsed = parseDockerStatsJsonLine(line, runId, design, scalingConfiguration, phase, hostLabel);
                if (parsed != null) {
                    samples.add(parsed);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            samples.add(errorSample(phase, hostLabel, "", e.getMessage()));
        }
    }

    @SuppressWarnings("unchecked")
    private void sampleRemoteDocker(String baseUrl, String phase) {
        String cleanUrl = DevopsHttp.stripTrailingSlash(baseUrl);
        DevopsHttp.Response listResp = http.get(cleanUrl + "/containers/json", Duration.ofSeconds(4));
        if (!listResp.is2xx() || !(listResp.jsonBody() instanceof List<?> containers)) {
            samples.add(errorSample(phase, cleanUrl, "", "Remote Docker API unreachable: " + listResp.error()));
            return;
        }
        for (Object item : containers) {
            if (!(item instanceof Map<?, ?> map)) continue;
            String id = String.valueOf(map.get("Id"));
            String name = id.substring(0, Math.min(12, id.length()));
            Object namesObj = map.get("Names");
            if (namesObj instanceof List<?> names && !names.isEmpty()) {
                name = String.valueOf(names.get(0)).replaceFirst("^/", "");
            }
            DevopsHttp.Response statResp = http.get(cleanUrl + "/containers/" + id + "/stats?stream=false",
                    Duration.ofSeconds(4));
            if (statResp.is2xx() && statResp.bodyAsMap() != null) {
                samples.add(parseRemoteDockerStats(statResp.bodyAsMap(), runId, design, scalingConfiguration,
                        phase, cleanUrl, name));
            }
        }
    }

    @SuppressWarnings("unchecked")
    static ResourceSample parseDockerStatsJsonLine(String jsonLine, String runId, String design,
                                                   String scalingConfiguration, String phase, String host) {
        try {
            Map<String, Object> item = GSON.fromJson(jsonLine, Map.class);
            if (item == null) return null;
            String name = str(item.get("Name"));
            if (name.isBlank()) name = str(item.get("Container"));
            double cpu = parsePercent(str(item.get("CPUPerc")));
            String memUsage = str(item.get("MemUsage")).split("/", 2)[0].trim();
            double memMiB = parseSizeBytes(memUsage) / (1024.0 * 1024.0);
            double[] net = parseIoPair(str(item.get("NetIO")));
            double[] blk = parseIoPair(str(item.get("BlockIO")));
            return new ResourceSample(RunArtifacts.utcNow(), runId, design, scalingConfiguration, phase,
                    host, name, cpu, memMiB, net[0], net[1], blk[0], blk[1], "");
        } catch (RuntimeException e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    static ResourceSample parseRemoteDockerStats(Map<String, Object> stats, String runId, String design,
                                                 String scalingConfiguration, String phase, String host,
                                                 String containerName) {
        double cpuPercent = 0.0;
        Map<String, Object> cpuStats = asMap(stats.get("cpu_stats"));
        Map<String, Object> preCpuStats = asMap(stats.get("precpu_stats"));
        if (cpuStats != null && preCpuStats != null) {
            double cpuDelta = num(asMap(cpuStats.get("cpu_usage")), "total_usage")
                    - num(asMap(preCpuStats.get("cpu_usage")), "total_usage");
            double sysDelta = num(cpuStats, "system_cpu_usage") - num(preCpuStats, "system_cpu_usage");
            double onlineCpus = num(cpuStats, "online_cpus");
            if (onlineCpus <= 0) onlineCpus = 1.0;
            if (sysDelta > 0 && cpuDelta > 0) {
                cpuPercent = (cpuDelta / sysDelta) * onlineCpus * 100.0;
            }
        }
        Map<String, Object> memStats = asMap(stats.get("memory_stats"));
        double memMiB = memStats != null ? num(memStats, "usage") / (1024.0 * 1024.0) : 0.0;

        double netRx = 0.0;
        double netTx = 0.0;
        Map<String, Object> networks = asMap(stats.get("networks"));
        if (networks != null) {
            for (Object netObj : networks.values()) {
                Map<String, Object> net = asMap(netObj);
                if (net != null) {
                    netRx += num(net, "rx_bytes");
                    netTx += num(net, "tx_bytes");
                }
            }
        }
        return new ResourceSample(RunArtifacts.utcNow(), runId, design, scalingConfiguration, phase,
                host, containerName, cpuPercent, memMiB, netRx, netTx, 0.0, 0.0, "");
    }

    public static double parsePercent(String raw) {
        if (raw == null || raw.isBlank()) return 0.0;
        String clean = raw.trim().replace("%", "");
        try {
            return Double.parseDouble(clean);
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    public static double parseSizeBytes(String raw) {
        if (raw == null || raw.isBlank()) return 0.0;
        Matcher m = SIZE_PATTERN.matcher(raw.trim());
        if (!m.find()) return 0.0;
        double amount = Double.parseDouble(m.group(1));
        String unit = m.group(2) == null ? "b" : m.group(2).toLowerCase(Locale.ROOT);
        double scale = switch (unit) {
            case "kb" -> 1_000.0;
            case "mb" -> 1_000_000.0;
            case "gb" -> 1_000_000_000.0;
            case "tb" -> 1_000_000_000_000.0;
            case "kib" -> 1024.0;
            case "mib" -> 1024.0 * 1024.0;
            case "gib" -> 1024.0 * 1024.0 * 1024.0;
            case "tib" -> 1024.0 * 1024.0 * 1024.0 * 1024.0;
            default -> 1.0;
        };
        return amount * scale;
    }

    public static double[] parseIoPair(String raw) {
        if (raw == null || raw.isBlank()) return new double[] {0.0, 0.0};
        String[] parts = raw.split("/");
        if (parts.length != 2) return new double[] {0.0, 0.0};
        return new double[] {parseSizeBytes(parts[0]), parseSizeBytes(parts[1])};
    }

    private ResourceSample errorSample(String phase, String host, String container, String error) {
        return new ResourceSample(RunArtifacts.utcNow(), runId, design, scalingConfiguration, phase,
                host, container, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, error == null ? "unknown error" : error);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object obj) {
        return obj instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    private static double num(Map<String, Object> map, String key) {
        if (map == null) return 0.0;
        Object val = map.get(key);
        return val instanceof Number n ? n.doubleValue() : 0.0;
    }

    private static String str(Object obj) {
        return obj == null ? "" : String.valueOf(obj);
    }
}
