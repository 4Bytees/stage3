#!/usr/bin/env python3
"""Generate report figures and LaTeX tables from benchmark run artifacts."""

import argparse
import csv
import datetime as dt
import json
import math
import pathlib
import statistics
import sys


ROOT = pathlib.Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "docs" / "benchmarks" / "runs"
DEFAULT_OUTPUT = ROOT / "report" / "generated"
SCALING_ORDER = ("baseline-2n", "3n", "4n", "process-scaling")


def read_json(path):
    if not path.is_file():
        return None
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def read_csv(path):
    if not path.is_file():
        return []
    with path.open(encoding="utf-8-sig", newline="") as source:
        return list(csv.DictReader(source))


def number(value, default=None):
    try:
        if value in (None, ""):
            return default
        parsed = float(value)
        return parsed if math.isfinite(parsed) else default
    except (TypeError, ValueError):
        return default


def bool_value(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("true", "1", "yes", "passing")


def load_runs(input_dir):
    runs = []
    if not input_dir.exists():
        return runs

    for run_dir in sorted(path for path in input_dir.iterdir() if path.is_dir()):
        run_id = run_dir.name
        benchmark = read_json(run_dir / "benchmark.json")
        if benchmark is None:
            search_rows = read_csv(run_dir / "search-summary.csv")
            ingest_rows = read_csv(run_dir / "ingestion-indexing.csv")
            freshness_rows = read_csv(run_dir / "freshness.csv")
            resource_rows = read_csv(run_dir / "resources.csv")
            incremental_rows = read_csv(run_dir / "incremental-indexing.csv")
            if any((search_rows, ingest_rows, freshness_rows, resource_rows, incremental_rows)):
                benchmark = {
                    "run_id": run_id,
                    "design": next((row.get("design") for row in ingest_rows if row.get("design")), ""),
                    "scaling_configuration": next(
                        (row.get("scaling_configuration") for row in ingest_rows
                         if row.get("scaling_configuration")), ""),
                    "search_load": search_rows,
                    "ingestion_and_indexing": ingest_rows,
                    "freshness": freshness_rows,
                    "resource_samples": resource_rows,
                    "fixed_batch_incremental_indexing": incremental_rows,
                }

        matrix = read_json(run_dir / "worker-matrix.json")
        if matrix is None:
            matrix_rows = read_csv(run_dir / "worker-matrix.csv")
            matrix = {"run_id": run_id, "operations": matrix_rows} if matrix_rows else None

        chaos = read_json(run_dir / "chaos.json")
        if chaos is None:
            availability = read_csv(run_dir / "chaos-availability.csv")
            observations = read_csv(run_dir / "chaos-traffic.csv")
            integrity = read_csv(run_dir / "chaos-integrity.csv")
            if any((availability, observations, integrity)):
                chaos = {
                    "run_id": run_id, "availability": availability,
                    "observations": observations, "integrity": integrity,
                }

        discovery = read_json(run_dir / "discovery-lifecycle.json")
        if discovery is None:
            observations = read_csv(run_dir / "discovery-lifecycle.csv")
            discovery = {"run_id": run_id, "observations": observations} if observations else None

        if benchmark or matrix or chaos or discovery:
            runs.append({
                "run_id": run_id, "benchmark": benchmark, "matrix": matrix,
                "chaos": chaos, "discovery": discovery,
            })
    return runs


def mock_runs():
    return [
        {
            "run_id": "mock-a-2n", "benchmark": {
                "run_id": "mock-a-2n", "design": "design-a",
                "scaling_configuration": "baseline-2n",
                "search_load": [
                    {"concurrency": 1, "requests_per_second": 32, "mean_ms": 24, "p95_ms": 41},
                    {"concurrency": 8, "requests_per_second": 116, "mean_ms": 59, "p95_ms": 103},
                ],
                "ingestion_and_indexing": [
                    {"cumulative_books": 100, "ingestion_docs_per_second": 22,
                     "index_docs_per_second": 18,
                     "estimated_postings_per_second": 180},
                ],
                "freshness": [{"found": True, "freshness_ms": 420}],
                "resource_samples": [
                    {"container": "node1-worker", "cpu_percent": 39, "mem_working_set_mib": 512},
                    {"container": "node2-worker", "cpu_percent": 44, "mem_working_set_mib": 540},
                ],
            }, "matrix": {
                "operations": [
                    {"task": "ingest", "worker_id": "worker-node1", "node_host": "node1",
                     "request_id": "mock-req-1", "task_id": "mock-task-1"},
                    {"task": "index", "worker_id": "worker-node2", "node_host": "node2",
                     "request_id": "mock-req-2", "task_id": "mock-task-2"},
                    {"task": "search", "worker_id": "worker-node3", "node_host": "node3",
                     "request_id": "mock-req-3", "task_id": ""},
                ],
            }, "chaos": None, "discovery": None,
        },
        {
            "run_id": "mock-b-3n", "benchmark": {
                "run_id": "mock-b-3n", "design": "design-b",
                "scaling_configuration": "3n",
                "search_load": [
                    {"concurrency": 1, "requests_per_second": 51, "mean_ms": 15, "p95_ms": 28},
                    {"concurrency": 8, "requests_per_second": 208, "mean_ms": 34, "p95_ms": 62},
                ],
                "ingestion_and_indexing": [
                    {"cumulative_books": 100, "ingestion_docs_per_second": 38,
                     "index_docs_per_second": 31,
                     "estimated_postings_per_second": 310},
                ],
                "freshness": [{"found": True, "freshness_ms": 185}],
                "resource_samples": [
                    {"container": "node1-worker", "cpu_percent": 50, "mem_working_set_mib": 620},
                    {"container": "node2-worker", "cpu_percent": 54, "mem_working_set_mib": 649},
                    {"container": "node3-worker", "cpu_percent": 48, "mem_working_set_mib": 600},
                ],
            }, "matrix": None, "chaos": {
                "run_id": "mock-b-3n", "containers": ["worker-node2"],
                    "availability": [
                        {"phase": "warmup", "http_200": 25, "http_5xx_or_timeout": 0},
                        {"phase": "unavailable_window", "http_200": 18, "http_5xx_or_timeout": 7},
                        {"phase": "recovery", "http_200": 24, "http_5xx_or_timeout": 1},
                    ],
                "observations": [
                    {"timestamp": "2025-11-01T10:00:00Z", "phase": "warmup",
                     "operation": "search", "http_status": 200, "latency_ms": 28},
                    {"timestamp": "2025-11-01T10:00:01Z", "phase": "unavailable_window",
                     "operation": "search", "http_status": 503, "latency_ms": 92},
                    {"timestamp": "2025-11-01T10:00:02Z", "phase": "recovery",
                     "operation": "search", "http_status": 200, "latency_ms": 35},
                    {"timestamp": "2025-11-01T10:00:01Z", "phase": "unavailable_window",
                     "operation": "readiness", "http_status": 503, "latency_ms": 6},
                ],
                "integrity": [
                    {"book_id": "9001", "ingested": True, "indexed": True,
                     "found_after_recovery": True, "duplicate_result_ids": False},
                ],
            }, "discovery": {
                "observations": [
                    {"timestamp": "2025-11-01T10:00:00Z", "passing_service_ids": ["worker-a"],
                     "gateway_http_status": 200},
                    {"timestamp": "2025-11-01T10:00:01Z", "passing_service_ids": [],
                     "gateway_http_status": 200},
                    {"timestamp": "2025-11-01T10:00:02Z", "passing_service_ids": ["worker-a"],
                     "gateway_http_status": 200},
                ],
            }},
    ]


def tex_escape(value):
    text = str(value if value not in (None, "") else "n/a")
    replacements = {
        "\\": r"\textbackslash{}", "&": r"\&", "%": r"\%", "$": r"\$",
        "#": r"\#", "_": r"\_", "{": r"\{", "}": r"\}",
        "~": r"\textasciitilde{}", "^": r"\textasciicircum{}",
    }
    return "".join(replacements.get(char, char) for char in text)


def write_table(output_path, caption, label, headers, rows):
    columns = "l" * len(headers)
    with output_path.open("w", encoding="utf-8", newline="\n") as output:
        output.write("\\begin{table}[htbp]\n\\centering\n\\scriptsize\n")
        output.write("\\caption{" + tex_escape(caption) + "}\n")
        output.write("\\label{" + tex_escape(label) + "}\n")
        output.write("\\resizebox{\\textwidth}{!}{%\n")
        output.write("\\begin{tabular}{" + columns + "}\n\\hline\n")
        output.write(" & ".join(tex_escape(value) for value in headers) + r" \\" + "\n\\hline\n")
        if rows:
            for row in rows:
                output.write(" & ".join(tex_escape(value) for value in row) + r" \\" + "\n")
        else:
            output.write("\\multicolumn{" + str(len(headers)) +
                         "}{c}{No matching run artifacts found} \\\\\n")
        output.write("\\hline\n\\end{tabular}%\n}\n\\end{table}\n")


def all_benchmarks(runs):
    records = []
    for run in runs:
        benchmark = run.get("benchmark")
        if not benchmark:
            continue
        records.append({
            "run_id": benchmark.get("run_id", run["run_id"]),
            "design": benchmark.get("design") or "unknown",
            "scaling": benchmark.get("scaling_configuration") or "unspecified",
            "benchmark": benchmark,
        })
    return records


def nice_design(value):
    return {"design-a": "Design A", "design-b": "Design B"}.get(value, value)


def scaling_rank(value):
    try:
        return SCALING_ORDER.index(value)
    except ValueError:
        return len(SCALING_ORDER)


def draw_empty(axis, title):
    axis.set_title(title)
    axis.text(0.5, 0.5, "No matching run data found", ha="center", va="center",
              transform=axis.transAxes, color="dimgray")
    axis.set_xticks([])
    axis.set_yticks([])


def generate_scaling_figure(records, output_path, plt):
    figure, axes = plt.subplots(1, 3, figsize=(15, 5))
    grouped = {}
    for record in records:
        for sample in record["benchmark"].get("search_load", []):
            concurrency = number(sample.get("concurrency"), 0)
            grouped.setdefault((record["design"], record["scaling"]), {}).setdefault(
                concurrency, []).append(sample)
    configurations = sorted(grouped, key=lambda item: (scaling_rank(item[1]), item[0]))
    labels = [nice_design(design) + "\n" + scaling for design, scaling in configurations]
    metrics = [
        ("requests_per_second", "Throughput (requests/s)"),
        ("mean_ms", "Mean latency (ms)"),
        ("p95_ms", "p95 latency (ms)"),
    ]
    if not configurations:
        for axis, (_, title) in zip(axes, metrics):
            draw_empty(axis, title)
    else:
        for axis, (key, title) in zip(axes, metrics):
            values = []
            for configuration in configurations:
                samples_by_concurrency = grouped[configuration]
                highest = max(samples_by_concurrency)
                values.append(statistics.mean(
                    number(sample.get(key), 0) or 0
                    for sample in samples_by_concurrency[highest]))
            axis.bar(range(len(labels)), values, color="#376996")
            axis.set_title(title)
            axis.set_xticks(range(len(labels)), labels, rotation=25, ha="right")
            axis.grid(axis="y", alpha=0.25)
    figure.suptitle("Search scaling and latency (highest measured concurrency per run)")
    figure.tight_layout()
    figure.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(figure)


def generate_indexing_figure(records, output_path, plt):
    figure, axes = plt.subplots(1, 2, figsize=(12, 5))
    grouped = {}
    for record in records:
        key = (record["design"], record["scaling"])
        benchmark = record["benchmark"]
        rows = benchmark.get("ingestion_and_indexing", [])
        if rows:
            largest = max(rows, key=lambda row: number(row.get("cumulative_books"), 0) or 0)
            freshness = [
                number(row.get("freshness_ms")) for row in benchmark.get("freshness", [])
                if bool_value(row.get("found", True)) and number(row.get("freshness_ms")) is not None
            ]
            grouped.setdefault(key, []).append({
                "docs": number(largest.get("index_docs_per_second"), 0) or 0,
                "postings": number(largest.get("estimated_postings_per_second"), 0) or 0,
                "freshness": statistics.mean(freshness) if freshness else None,
            })
    configurations = sorted(grouped, key=lambda item: (scaling_rank(item[1]), item[0]))
    labels = [nice_design(design) + "\n" + scaling for design, scaling in configurations]
    if not configurations:
        draw_empty(axes[0], "Indexing throughput (docs/s and postings/s)")
        draw_empty(axes[1], "Index freshness (ms)")
    else:
        positions = list(range(len(labels)))
        docs = [statistics.mean(item["docs"] for item in grouped[key]) for key in configurations]
        postings = [statistics.mean(item["postings"] for item in grouped[key]) for key in configurations]
        width = 0.38
        axes[0].bar([pos - width / 2 for pos in positions], docs, width, label="Docs/s")
        axes[0].bar([pos + width / 2 for pos in positions], postings, width, label="Postings/s")
        axes[0].set_title("Indexing throughput at largest corpus tier")
        axes[0].set_ylabel("Operations per second")
        axes[0].legend()
        axes[0].set_xticks(positions, labels, rotation=25, ha="right")
        axes[0].grid(axis="y", alpha=0.25)
        freshness_values = [
            statistics.mean([item["freshness"] for item in grouped[key]
                             if item["freshness"] is not None])
            if any(item["freshness"] is not None for item in grouped[key]) else 0
            for key in configurations
        ]
        axes[1].bar(positions, freshness_values, color="#d17a22")
        axes[1].set_title("Index freshness (ms from durable ingestion to search visibility)")
        axes[1].set_xticks(positions, labels, rotation=25, ha="right")
        axes[1].grid(axis="y", alpha=0.25)
    figure.tight_layout()
    figure.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(figure)


def generate_resource_figure(records, output_path, plt):
    grouped = {}
    for record in records:
        for sample in record["benchmark"].get("resource_samples", []):
            node = sample.get("node_host") or sample.get("container") or "unknown-node"
            cpu = number(sample.get("cpu_percent"))
            memory = number(sample.get("mem_working_set_mib"))
            if cpu is None and memory is None:
                continue
            values = grouped.setdefault((record["design"], node), {"cpu": [], "memory": []})
            if cpu is not None:
                values["cpu"].append(cpu)
            if memory is not None:
                values["memory"].append(memory)
    figure, axes = plt.subplots(1, 2, figsize=(13, 5))
    keys = sorted(grouped)
    labels = [nice_design(design) + "\n" + node for design, node in keys]
    if not keys:
        draw_empty(axes[0], "Mean CPU by node (%)")
        draw_empty(axes[1], "Mean resident memory by node (MiB)")
    else:
        cpu = [statistics.mean(grouped[key]["cpu"]) if grouped[key]["cpu"] else 0 for key in keys]
        memory = [statistics.mean(grouped[key]["memory"]) if grouped[key]["memory"] else 0 for key in keys]
        axes[0].bar(range(len(keys)), cpu, color="#548c2f")
        axes[0].set_title("Mean CPU by node (%)")
        axes[1].bar(range(len(keys)), memory, color="#6c5b7b")
        axes[1].set_title("Mean resident memory by node (MiB)")
        for axis in axes:
            axis.set_xticks(range(len(keys)), labels, rotation=25, ha="right")
            axis.grid(axis="y", alpha=0.25)
    figure.suptitle("Resource footprint during sustained load")
    figure.tight_layout()
    figure.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(figure)


def parse_timestamp(value):
    if not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return parsed
    except ValueError:
        return None


def generate_chaos_figure(runs, output_path, plt, mdates):
    figure, axes = plt.subplots(3, 1, figsize=(12, 9), sharex=True)
    plotted = False
    for run in runs:
        chaos = run.get("chaos")
        if chaos:
            search = [item for item in chaos.get("observations", [])
                      if item.get("operation", "search") == "search"]
            points = [(parse_timestamp(item.get("timestamp")), item) for item in search]
            points = [(stamp, item) for stamp, item in points if stamp is not None]
            points.sort(key=lambda pair: pair[0])
            if points:
                x = [stamp for stamp, _ in points]
                success = [100 if number(item.get("http_status")) == 200 else 0 for _, item in points]
                latency = [number(item.get("latency_ms"), 0) or 0 for _, item in points]
                rolling = [statistics.mean(success[max(0, i - 9):i + 1])
                           for i in range(len(success))]
                stopped = len(chaos.get("containers", []))
                label = run["run_id"] + " (" + str(stopped) + " node/container)"
                axes[0].plot(x, rolling, marker=".", linewidth=1, label=label)
                axes[1].plot(x, latency, marker=".", linewidth=1, label=label)
                plotted = True

            readiness = [item for item in chaos.get("observations", [])
                         if item.get("operation") == "readiness"]
            readiness_points = [(parse_timestamp(item.get("timestamp")), item) for item in readiness]
            readiness_points = [(stamp, item) for stamp, item in readiness_points if stamp is not None]
            readiness_points.sort(key=lambda pair: pair[0])
            if readiness_points:
                axes[2].step([stamp for stamp, _ in readiness_points],
                             [100 if number(item.get("http_status")) == 200 else 0
                              for _, item in readiness_points],
                             where="post", label=run["run_id"] + " readiness")
                plotted = True

        discovery = run.get("discovery")
        if discovery:
            samples = discovery.get("observations", [])
            points = [(parse_timestamp(item.get("timestamp")), item) for item in samples]
            points = [(stamp, item) for stamp, item in points if stamp is not None]
            points.sort(key=lambda pair: pair[0])
            if points:
                axes[2].step([stamp for stamp, _ in points],
                             [100 if item.get("passing_service_ids") else 0 for _, item in points],
                             where="post", linestyle="--", label=run["run_id"] + " Consul passing")
                axes[2].step([stamp for stamp, _ in points],
                             [100 if number(item.get("gateway_http_status")) == 200 else 0
                              for _, item in points],
                             where="post", linestyle=":", label=run["run_id"] + " gateway")
                plotted = True

    if plotted:
        axes[0].set_ylim(-5, 105)
        axes[0].set_ylabel("HTTP 200 (%)")
        axes[0].set_title("Rolling search success rate")
        axes[1].set_ylabel("Latency (ms)")
        axes[1].set_title("Search latency")
        axes[2].set_ylim(-5, 105)
        axes[2].set_ylabel("Ready / passing (%)")
        axes[2].set_title("Readiness, Consul health, and gateway availability")
        axes[2].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S"))
        axes[2].set_xlabel("UTC timestamp")
        for axis in axes:
            axis.grid(alpha=0.25)
            axis.legend(loc="best", fontsize="small")
    else:
        for axis, title in zip(axes, (
                "Rolling search success rate", "Search latency",
                "Readiness, Consul health, and gateway availability")):
            draw_empty(axis, title)
    figure.suptitle("Chaos experiment timeline (timestamps from run artifacts)")
    figure.tight_layout()
    figure.savefig(output_path, dpi=300, bbox_inches="tight")
    plt.close(figure)


def collect_matrix_rows(runs):
    rows = []
    for run in runs:
        matrix = run.get("matrix")
        if not matrix:
            continue
        workers = {}
        for operation in matrix.get("operations", []):
            worker_key = (operation.get("node_host") or "unknown-node",
                          operation.get("worker_id") or "unknown-worker")
            row = workers.setdefault(worker_key, {"ingest": [], "index": [], "search": []})
            task = operation.get("task")
            if task not in row:
                continue
            evidence = [value for value in (operation.get("request_id"), operation.get("task_id"))
                        if value]
            if operation.get("http_status") not in (None, ""):
                evidence.append("HTTP " + str(operation["http_status"]))
            row[task].append("; ".join(evidence) if evidence else "recorded")
        for (node_host, worker_id), tasks in sorted(workers.items()):
            rows.append([
                run["run_id"], node_host, worker_id,
                " | ".join(tasks["ingest"]) or "n/a",
                " | ".join(tasks["index"]) or "n/a",
                " | ".join(tasks["search"]) or "n/a",
            ])
    return rows


def collect_benchmark_rows(records):
    rows = []
    for record in records:
        benchmark = record["benchmark"]
        largest = max(benchmark.get("ingestion_and_indexing", []),
                      key=lambda row: number(row.get("cumulative_books"), 0) or 0, default={})
        freshness = [
            number(item.get("freshness_ms")) for item in benchmark.get("freshness", [])
            if bool_value(item.get("found", True)) and number(item.get("freshness_ms")) is not None
        ]
        search_rows = benchmark.get("search_load", [])
        highest_concurrency = max(
            (number(item.get("concurrency"), 0) or 0 for item in search_rows), default=0)
        highest_load = [item for item in search_rows
                        if (number(item.get("concurrency"), 0) or 0) == highest_concurrency]
        rows.append([
            record["run_id"], nice_design(record["design"]), record["scaling"],
            f"{number(largest.get('ingestion_docs_per_second'), 0) or 0:.2f}",
            f"{number(largest.get('index_docs_per_second'), 0) or 0:.2f}",
            f"{number(largest.get('estimated_postings_per_second'), 0) or 0:.2f}",
            f"{statistics.mean(freshness):.2f}" if freshness else "n/a",
            f"{statistics.mean(number(item.get('requests_per_second'), 0) or 0 for item in highest_load):.2f}"
            if highest_load else "n/a",
            str(highest_concurrency) if highest_load else "n/a",
        ])
    return rows


def collect_chaos_rows(runs):
    rows = []
    for run in runs:
        chaos = run.get("chaos")
        if not chaos:
            continue
        availability = {item.get("phase"): item for item in chaos.get("availability", [])}
        integrity = chaos.get("integrity", [])
        duplicates = sum(1 for item in integrity if bool_value(item.get("duplicate_result_ids")))
        lost = sum(1 for item in integrity if bool_value(item.get("ingested"))
                   and not bool_value(item.get("found_after_recovery")))
        containers = chaos.get("containers", [])
        for phase in ("warmup", "unavailable_window", "recovery"):
            item = availability.get(phase, {})
            rows.append([
                run["run_id"], len(containers) or "n/a", phase,
                item.get("http_200", "n/a"), item.get("http_5xx_or_timeout", "n/a"),
                len(integrity), lost, duplicates,
            ])
    return rows


def generate_artifacts(runs, output_dir):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.dates as mdates
        import matplotlib.pyplot as plt
    except ImportError as error:
        raise RuntimeError(
            "Matplotlib is required; install it with `python -m pip install matplotlib`."
        ) from error

    output_dir.mkdir(parents=True, exist_ok=True)
    records = all_benchmarks(runs)
    generate_scaling_figure(records, output_dir / "fig_scaling_throughput_latency.png", plt)
    generate_indexing_figure(records, output_dir / "fig_indexing_and_freshness.png", plt)
    generate_resource_figure(records, output_dir / "fig_resource_footprint.png", plt)
    generate_chaos_figure(runs, output_dir / "fig_chaos_timeline.png", plt, mdates)

    write_table(
        output_dir / "table_node_task_matrix.tex",
        "Node-by-task execution evidence.", "tab:node-task-matrix",
        ["run_id", "Node host", "Worker ID", "Crawl / ingest evidence",
         "Index evidence", "Search evidence"],
        collect_matrix_rows(runs),
    )
    write_table(
        output_dir / "table_benchmark_comparison.tex",
        "Benchmark comparison by design and scaling configuration.", "tab:benchmark-comparison",
        ["run_id", "Design", "Configuration", "Ingest docs/s", "Index docs/s", "Postings/s",
         "Freshness ms", "Search req/s", "Concurrency"],
        collect_benchmark_rows(records),
    )
    write_table(
        output_dir / "table_chaos_integrity.tex",
        "Availability phases and post-recovery integrity reconciliation.", "tab:chaos-integrity",
        ["run_id", "Stopped nodes", "Phase", "HTTP 200", "5xx/timeouts",
         "IDs checked", "Missing IDs", "Duplicate results"],
        collect_chaos_rows(runs),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=pathlib.Path, default=DEFAULT_INPUT,
                        help="Directory containing docs/benchmarks/runs/<run_id>/ artifacts")
    parser.add_argument("--output-dir", type=pathlib.Path, default=DEFAULT_OUTPUT,
                        help="Directory for generated PNG figures and LaTeX tables")
    parser.add_argument("--mock-sample", action="store_true",
                        help="Use ephemeral synthetic data to exercise every figure and table")
    args = parser.parse_args()

    runs = mock_runs() if args.mock_sample else load_runs(args.input_dir)
    try:
        generate_artifacts(runs, args.output_dir)
    except RuntimeError as error:
        print(str(error), file=sys.stderr)
        return 1
    print(f"Generated report artifacts in {args.output_dir} from "
          f"{'mock sample' if args.mock_sample else str(len(runs)) + ' run(s)'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
