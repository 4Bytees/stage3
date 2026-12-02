#!/usr/bin/env python3
"""Run deterministic ingestion/indexing, freshness, sustained-search, and resource benchmarks.

Configure workers with GUTENBERG_URL_TEMPLATE=http://<fixture-host>:8090/%d and run
serve_benchmark_corpus.py on a host reachable by the crawler workers.
"""

import argparse
import concurrent.futures
import json
import math
import re
import subprocess
import threading
import time
import urllib.parse

from cluster_common import base26_slug, header, new_run_id, request, run_dir, utc_now, write_csv, write_json


def percentile(values, percentile_value):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(percentile_value * len(ordered)) - 1)
    return ordered[index]


def result_contains_book(response, book_id):
    body = response.get("body")
    if not isinstance(body, dict):
        return False
    return any(str(item.get("id")) == str(book_id) for item in body.get("results", [])
               if isinstance(item, dict))


def wait_for_book(gateway_url, book_id, deadline_seconds, freshness_started):
    query = "idtermx" + base26_slug(book_id)
    encoded = urllib.parse.urlencode({"q": query})
    deadline = time.monotonic() + deadline_seconds
    last_result = None
    while time.monotonic() < deadline:
        last_result = request("GET", gateway_url.rstrip("/") + "/search?" + encoded, timeout=5)
        if last_result.get("status") == 200 and result_contains_book(last_result, book_id):
            return (time.monotonic() - freshness_started) * 1000.0, last_result
        time.sleep(0.1)
    return None, last_result


def parse_size(value):
    match = re.match(r"\s*([0-9.]+)\s*([kmgt]?i?b)?", value or "", re.IGNORECASE)
    if not match:
        return 0.0
    amount = float(match.group(1))
    unit = (match.group(2) or "b").lower()
    scale = {"b": 1, "kb": 1000, "mb": 1000 ** 2, "gb": 1000 ** 3,
             "tb": 1000 ** 4, "kib": 1024, "mib": 1024 ** 2,
             "gib": 1024 ** 3, "tib": 1024 ** 4}
    return amount * scale.get(unit, 1)


def parse_io(value):
    parts = [part.strip() for part in (value or "").split("/")]
    if len(parts) != 2:
        return 0.0, 0.0
    return parse_size(parts[0]), parse_size(parts[1])


def sample_docker_stats(container_names, run_id, design, scaling_configuration, samples, stop_event):
    while not stop_event.is_set():
        if container_names:
            command = ["docker", "stats", "--no-stream", "--format", "{{json .}}"] + container_names
            try:
                completed = subprocess.run(command, capture_output=True, text=True, timeout=10, check=False)
                if completed.returncode == 0:
                    for line in completed.stdout.splitlines():
                        try:
                            item = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        net_in, net_out = parse_io(item.get("NetIO", ""))
                        block_read, block_write = parse_io(item.get("BlockIO", ""))
                        cpu = (item.get("CPUPerc", "0%").strip().rstrip("%") or "0")
                        memory = item.get("MemUsage", "0B / 0B").split("/", 1)[0].strip()
                        samples.append({
                            "timestamp": utc_now(), "run_id": run_id,
                            "design": design, "scaling_configuration": scaling_configuration,
                            "container": item.get("Name") or item.get("Container", ""),
                            "cpu_percent": float(cpu), "mem_working_set_mib": parse_size(memory) / (1024 ** 2),
                            "net_in_bytes": net_in, "net_out_bytes": net_out,
                            "block_read_bytes": block_read, "block_write_bytes": block_write,
                        })
                else:
                    samples.append({
                        "timestamp": utc_now(), "run_id": run_id, "design": design,
                        "scaling_configuration": scaling_configuration, "error": completed.stderr.strip(),
                    })
            except (OSError, subprocess.TimeoutExpired) as error:
                samples.append({
                    "timestamp": utc_now(), "run_id": run_id, "design": design,
                    "scaling_configuration": scaling_configuration, "error": str(error),
                })
        stop_event.wait(1.0)


def run_search_load(gateway_url, concurrency, duration_seconds, warmup_requests, query, run_id, tier):
    encoded_query = urllib.parse.urlencode({"q": query})
    search_url = gateway_url.rstrip("/") + "/search?" + encoded_query
    warmup = []
    for _ in range(warmup_requests):
        result = request("GET", search_url, timeout=10)
        warmup.append({"status": result.get("status"), "latency_ms": result.get("latency_ms")})

    deadline = time.monotonic() + duration_seconds
    observations = []
    lock = threading.Lock()

    def worker_loop(worker_number):
        own = []
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            result = request("GET", search_url, timeout=max(0.1, min(10, remaining)))
            own.append({
                "timestamp": utc_now(), "run_id": run_id, "tier": tier,
                "concurrency": concurrency, "worker_thread": worker_number,
                "http_status": result.get("status"), "latency_ms": result.get("latency_ms"),
                "worker_id": header(result, "X-Worker-Id"),
                "node_host": header(result, "X-Node-Host"),
                "error": result.get("error", ""),
            })
        with lock:
            observations.extend(own)

    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as executor:
        futures = [executor.submit(worker_loop, index) for index in range(concurrency)]
        for future in futures:
            future.result()
    elapsed = time.monotonic() - started
    latencies = [item["latency_ms"] for item in observations if item["latency_ms"] is not None]
    errors = sum(1 for item in observations if item["http_status"] != 200)
    summary = {
        "timestamp": utc_now(), "run_id": run_id, "tier": tier, "concurrency": concurrency,
        "duration_seconds": elapsed, "requests": len(observations),
        "requests_per_second": len(observations) / elapsed if elapsed else 0,
        "mean_ms": sum(latencies) / len(latencies) if latencies else 0,
        "p50_ms": percentile(latencies, 0.50), "p95_ms": percentile(latencies, 0.95),
        "p99_ms": percentile(latencies, 0.99), "max_ms": max(latencies, default=0),
        "errors": errors, "warmup_requests": len(warmup),
        "warmup_errors": sum(1 for item in warmup if item["status"] != 200),
    }
    return summary, observations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ingest-url", required=True, help="Worker base URL with the crawl role")
    parser.add_argument("--index-url", required=True, help="Worker base URL with the index role")
    parser.add_argument("--gateway-url", required=True, help="Public gateway base URL")
    parser.add_argument("--batch-sizes", default="10,25,50,100")
    parser.add_argument("--incremental-batch-size", type=int, default=10)
    parser.add_argument("--book-id-start", type=int, default=100000)
    parser.add_argument("--postings-per-book", type=int, default=10,
                        help="Expected unique terms per deterministic fixture document")
    parser.add_argument("--concurrency", default="1,8,16")
    parser.add_argument("--duration-seconds", type=int, default=15)
    parser.add_argument("--warmup-requests", type=int, default=10)
    parser.add_argument("--search-query", default="commonterm")
    parser.add_argument("--freshness-timeout-seconds", type=int, default=120)
    parser.add_argument("--containers", default="", help="Comma-separated local Docker container names for telemetry")
    parser.add_argument("--design", required=True, choices=("design-a", "design-b"),
                        help="Architecture under test")
    parser.add_argument("--scaling-configuration", required=True,
                        choices=("baseline-2n", "3n", "4n", "process-scaling"),
                        help="Scaling configuration label used in report artifacts")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    if args.duration_seconds < 15 or args.duration_seconds > 30:
        parser.error("--duration-seconds must be between 15 and 30 seconds")
    run_id = args.run_id or new_run_id()
    output_dir = run_dir(run_id)
    tiers = sorted({int(item) for item in args.batch_sizes.split(",") if item.strip()})
    concurrencies = [int(item) for item in args.concurrency.split(",") if item.strip()]
    if (not tiers or any(value < 1 for value in tiers) or any(value < 1 for value in concurrencies)
            or args.incremental_batch_size < 1):
        parser.error("Batch sizes, incremental batch size, and concurrency levels must be positive integers")

    ingestion_rows = []
    incremental_rows = []
    freshness_rows = []
    resource_samples = []
    indexed_so_far = 0
    for tier_index, target_size in enumerate(tiers):
        if target_size <= indexed_so_far:
            continue
        new_ids = list(range(args.book_id_start + indexed_so_far,
                             args.book_id_start + target_size))
        ingest_started = time.monotonic()
        durable_times = {}
        for book_id in new_ids:
            ingested = request("POST", f"{args.ingest_url.rstrip('/')}/ingest/{book_id}?wait=true",
                               timeout=310)
            if ingested.get("status") not in (200, 202):
                raise RuntimeError(f"Ingestion failed for book {book_id}: {ingested}")
            status = ingested.get("body", {}).get("status") if isinstance(ingested.get("body"), dict) else None
            deadline = time.monotonic() + 300
            while status not in ("downloaded", "already_downloaded", "available") and time.monotonic() < deadline:
                check = request("GET", f"{args.ingest_url.rstrip('/')}/ingest/status/{book_id}", timeout=15)
                status = check.get("body", {}).get("status") if isinstance(check.get("body"), dict) else None
                if status == "failed":
                    raise RuntimeError(f"Crawl failed for book {book_id}: {check}")
                time.sleep(0.2)
            if status not in ("downloaded", "already_downloaded", "available"):
                raise TimeoutError(f"Book {book_id} was not durably ingested within 300 seconds")
            durable_times[book_id] = time.monotonic()
        ingest_elapsed = time.monotonic() - ingest_started

        index_started = time.monotonic()
        indexed_times = {}
        for book_id in new_ids:
            indexed = request("POST", f"{args.index_url.rstrip('/')}/internal/index/update/{book_id}",
                              timeout=120)
            if indexed.get("status") != 200:
                raise RuntimeError(f"Indexing failed for book {book_id}: {indexed}")
            indexed_times[book_id] = time.monotonic()
        index_elapsed = time.monotonic() - index_started

        for book_id in new_ids:
            freshness_ms, search_result = wait_for_book(args.gateway_url, book_id,
                                                        args.freshness_timeout_seconds,
                                                        durable_times[book_id])
            freshness_rows.append({
                "timestamp": utc_now(), "run_id": run_id, "design": args.design,
                "scaling_configuration": args.scaling_configuration, "book_id": book_id,
                "ingested_at_monotonic": durable_times[book_id],
                "indexed_at_monotonic": indexed_times[book_id],
                "freshness_ms": freshness_ms, "search_http_status": search_result.get("status")
                if search_result else None,
                "worker_id": header(search_result or {}, "X-Worker-Id"),
                "served_version": header(search_result or {}, "X-Served-Version"),
                "found": freshness_ms is not None,
            })
        ingestion_rows.append({
            "timestamp": utc_now(), "run_id": run_id, "design": args.design,
            "scaling_configuration": args.scaling_configuration, "cumulative_books": target_size,
            "incremental_books": len(new_ids), "ingestion_elapsed_seconds": ingest_elapsed,
            "ingestion_docs_per_second": len(new_ids) / ingest_elapsed if ingest_elapsed else 0,
            "index_elapsed_seconds": index_elapsed,
            "index_docs_per_second": len(new_ids) / index_elapsed if index_elapsed else 0,
            "estimated_postings": len(new_ids) * args.postings_per_book,
            "estimated_postings_per_second": len(new_ids) * args.postings_per_book / index_elapsed
            if index_elapsed else 0,
        })

        incremental_start_id = args.book_id_start + max(tiers) + tier_index * args.incremental_batch_size + 1
        incremental_ids = range(incremental_start_id,
                                incremental_start_id + args.incremental_batch_size)
        incremental_ingest_started = time.monotonic()
        for book_id in incremental_ids:
            ingested = request("POST", f"{args.ingest_url.rstrip('/')}/ingest/{book_id}?wait=true",
                               timeout=310)
            if ingested.get("status") not in (200, 202):
                raise RuntimeError(f"Incremental ingestion failed for book {book_id}: {ingested}")
            status = ingested.get("body", {}).get("status") if isinstance(ingested.get("body"), dict) else None
            deadline = time.monotonic() + 300
            while status not in ("downloaded", "already_downloaded", "available") and time.monotonic() < deadline:
                check = request("GET", f"{args.ingest_url.rstrip('/')}/ingest/status/{book_id}", timeout=15)
                status = check.get("body", {}).get("status") if isinstance(check.get("body"), dict) else None
                if status == "failed":
                    raise RuntimeError(f"Incremental crawl failed for book {book_id}: {check}")
                time.sleep(0.2)
            if status not in ("downloaded", "already_downloaded", "available"):
                raise TimeoutError(f"Incremental book {book_id} was not durably ingested within 300 seconds")
        incremental_ingest_elapsed = time.monotonic() - incremental_ingest_started
        incremental_index_started = time.monotonic()
        for book_id in incremental_ids:
            indexed = request("POST", f"{args.index_url.rstrip('/')}/internal/index/update/{book_id}",
                              timeout=120)
            if indexed.get("status") != 200:
                raise RuntimeError(f"Incremental indexing failed for book {book_id}: {indexed}")
        incremental_index_elapsed = time.monotonic() - incremental_index_started
        incremental_rows.append({
            "timestamp": utc_now(), "run_id": run_id, "design": args.design,
            "scaling_configuration": args.scaling_configuration, "baseline_books": target_size,
            "index_size_before": target_size + tier_index * args.incremental_batch_size,
            "batch_books": args.incremental_batch_size,
            "ingestion_elapsed_seconds": incremental_ingest_elapsed,
            "index_elapsed_seconds": incremental_index_elapsed,
            "index_docs_per_second": args.incremental_batch_size / incremental_index_elapsed
            if incremental_index_elapsed else 0,
            "estimated_postings": args.incremental_batch_size * args.postings_per_book,
            "estimated_postings_per_second": args.incremental_batch_size * args.postings_per_book
            / incremental_index_elapsed if incremental_index_elapsed else 0,
        })
        indexed_so_far = target_size

    search_summaries = []
    search_observations = []
    stop_event = threading.Event()
    docker_containers = [name.strip() for name in args.containers.split(",") if name.strip()]
    telemetry_thread = threading.Thread(target=sample_docker_stats,
                                        args=(docker_containers, run_id, args.design,
                                              args.scaling_configuration, resource_samples, stop_event),
                                        daemon=True)
    telemetry_thread.start()
    try:
        for concurrency in concurrencies:
            summary, observations = run_search_load(
                args.gateway_url, concurrency, args.duration_seconds, args.warmup_requests,
                args.search_query, run_id, concurrency)
            search_summaries.append(summary)
            search_observations.extend(observations)
    finally:
        stop_event.set()
        telemetry_thread.join(timeout=12)

    write_json(output_dir / "benchmark.json", {
        "run_id": run_id, "design": args.design,
        "scaling_configuration": args.scaling_configuration,
        "batch_sizes": tiers, "concurrency": concurrencies,
        "ingestion_and_indexing": ingestion_rows, "freshness": freshness_rows,
        "fixed_batch_incremental_indexing": incremental_rows,
        "search_load": search_summaries, "resource_samples": resource_samples,
    })
    write_csv(output_dir / "ingestion-indexing.csv", ingestion_rows, [
        "timestamp", "run_id", "design", "scaling_configuration", "cumulative_books", "incremental_books",
        "ingestion_elapsed_seconds", "index_elapsed_seconds",
        "ingestion_docs_per_second", "index_docs_per_second", "estimated_postings",
        "estimated_postings_per_second",
    ])
    write_csv(output_dir / "incremental-indexing.csv", incremental_rows, [
        "timestamp", "run_id", "design", "scaling_configuration", "baseline_books", "index_size_before", "batch_books",
        "ingestion_elapsed_seconds", "index_elapsed_seconds", "index_docs_per_second",
        "estimated_postings", "estimated_postings_per_second",
    ])
    write_csv(output_dir / "freshness.csv", freshness_rows, [
        "timestamp", "run_id", "design", "scaling_configuration", "book_id", "freshness_ms", "search_http_status",
        "worker_id", "served_version", "found",
    ])
    write_csv(output_dir / "search-load.csv", search_observations, [
        "timestamp", "run_id", "tier", "concurrency", "worker_thread", "http_status",
        "latency_ms", "worker_id", "node_host", "error",
    ])
    write_csv(output_dir / "search-summary.csv", search_summaries, [
        "timestamp", "run_id", "tier", "concurrency", "duration_seconds", "requests",
        "requests_per_second", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms", "errors",
        "warmup_requests", "warmup_errors",
    ])
    write_csv(output_dir / "resources.csv", resource_samples, [
        "timestamp", "run_id", "design", "scaling_configuration", "container", "cpu_percent", "mem_working_set_mib",
        "net_in_bytes", "net_out_bytes", "block_read_bytes", "block_write_bytes", "error",
    ])
    with open(output_dir / "benchmark.md", "w", encoding="utf-8", newline="\n") as output:
        output.write(f"# Benchmark run — {run_id}\n\n")
        output.write("Posting throughput is estimated from the configured deterministic fixture term count; "
                     "Docker resource samples are collected concurrently with sustained search load.\n\n")
        output.write("| Cumulative docs | Added docs | Ingest docs/s | Index docs/s | Estimated postings/s |\n")
        output.write("|---:|---:|---:|---:|---:|\n")
        for row in ingestion_rows:
            output.write(f"| {row['cumulative_books']} | {row['incremental_books']} | "
                         f"{row['ingestion_docs_per_second']:.3f} | {row['index_docs_per_second']:.3f} | "
                         f"{row['estimated_postings_per_second']:.3f} |\n")
        output.write("\n## Fixed-batch incremental indexing\n\n")
        output.write("| Index size before | Added docs | Index docs/s | Estimated postings/s |\n")
        output.write("|---:|---:|---:|---:|\n")
        for row in incremental_rows:
            output.write(f"| {row['index_size_before']} | {row['batch_books']} | "
                         f"{row['index_docs_per_second']:.3f} | "
                         f"{row['estimated_postings_per_second']:.3f} |\n")
        output.write("\n| Concurrency | req/s | Mean ms | p50 ms | p95 ms | p99 ms | Max ms | Errors |\n")
        output.write("|---:|---:|---:|---:|---:|---:|---:|---:|\n")
        for row in search_summaries:
            output.write(f"| {row['concurrency']} | {row['requests_per_second']:.3f} | "
                         f"{row['mean_ms']:.2f} | {row['p50_ms']:.2f} | {row['p95_ms']:.2f} | "
                         f"{row['p99_ms']:.2f} | {row['max_ms']:.2f} | {row['errors']} |\n")
    print(output_dir)


if __name__ == "__main__":
    main()
