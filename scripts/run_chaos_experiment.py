#!/usr/bin/env python3
"""Run bounded search and ingest/index traffic while explicitly stopping Docker containers.

Disruption is disabled unless --confirm-disruption is supplied with one or two exact
container names. The script attempts to restart every container it stopped in a finally block.
"""

import argparse
import threading
import time
import urllib.parse
import subprocess

from cluster_common import base26_slug, header, new_run_id, request, run_dir, utc_now, write_csv, write_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway-url", required=True)
    parser.add_argument("--ingest-url", required=True)
    parser.add_argument("--index-url", required=True)
    parser.add_argument("--containers", required=True,
                        help="One or two exact local Docker container names to stop and restart")
    parser.add_argument("--confirm-disruption", action="store_true",
                        help="Explicitly authorize stopping the named containers")
    parser.add_argument("--failure-seconds", type=int, default=20)
    parser.add_argument("--recovery-seconds", type=int, default=20)
    parser.add_argument("--warmup-seconds", type=int, default=5)
    parser.add_argument("--interval-seconds", type=float, default=0.25)
    parser.add_argument("--book-id-start", type=int, default=200000)
    parser.add_argument("--max-ingest-books", type=int, default=10)
    parser.add_argument("--max-index-updates", type=int, default=100)
    parser.add_argument("--ready-urls", default="",
                        help="Comma-separated worker URLs whose /ready endpoint should be sampled")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    containers = [name.strip() for name in args.containers.split(",") if name.strip()]
    if not args.confirm_disruption:
        parser.error("Pass --confirm-disruption to authorize the requested node stop")
    if not 1 <= len(containers) <= 2:
        parser.error("Exactly one or two container names must be provided")
    if min(args.failure_seconds, args.recovery_seconds, args.warmup_seconds) < 1:
        parser.error("All experiment windows must be at least one second")
    if args.max_ingest_books < 1 or args.max_index_updates < 1 or args.interval_seconds <= 0:
        parser.error("Ingest/index bounds and the traffic interval must be positive")

    run_id = args.run_id or new_run_id()
    output_dir = run_dir(run_id)
    stop_event = threading.Event()
    state_lock = threading.Lock()
    data_lock = threading.Lock()
    phase = {"name": "warmup"}
    observations = []
    attempted_ids = set()
    ingested_ids = set()
    indexed_ids = set()
    integrity_events = []
    next_id = [args.book_id_start]
    index_attempt_count = [0]
    ready_urls = [url.strip().rstrip("/") for url in args.ready_urls.split(",") if url.strip()]

    def current_phase():
        with state_lock:
            return phase["name"]

    def set_phase(name):
        with state_lock:
            phase["name"] = name

    def search_traffic():
        url = args.gateway_url.rstrip("/") + "/search?" + urllib.parse.urlencode({"q": "commonterm"})
        while not stop_event.is_set():
            result = request("GET", url, timeout=5)
            observations.append({
                "timestamp": utc_now(), "phase": current_phase(), "operation": "search",
                "http_status": result.get("status"), "latency_ms": result.get("latency_ms"),
                "worker_id": header(result, "X-Worker-Id"), "node_host": header(result, "X-Node-Host"),
                "error": result.get("error", ""),
            })
            for ready_url in ready_urls:
                readiness = request("GET", ready_url + "/ready", timeout=5)
                observations.append({
                    "timestamp": utc_now(), "phase": current_phase(), "operation": "readiness",
                    "http_status": readiness.get("status"),
                    "latency_ms": readiness.get("latency_ms"),
                    "worker_id": header(readiness, "X-Worker-Id"),
                    "node_host": header(readiness, "X-Node-Host"), "error": readiness.get("error", ""),
                })
            stop_event.wait(args.interval_seconds)

    def ingest_traffic():
        while not stop_event.is_set():
            with data_lock:
                at_limit = len(attempted_ids) >= args.max_ingest_books
            if at_limit:
                stop_event.wait(args.interval_seconds)
                continue
            book_id = next_id[0]
            next_id[0] += 1
            with data_lock:
                attempted_ids.add(book_id)
            result = request("POST", f"{args.ingest_url.rstrip('/')}/ingest/{book_id}", timeout=10)
            body = result.get("body")
            status = body.get("status") if isinstance(body, dict) else None
            if result.get("status") == 200 and status in ("downloaded", "already_downloaded"):
                with data_lock:
                    ingested_ids.add(book_id)
            observations.append({
                "timestamp": utc_now(), "phase": current_phase(), "operation": "ingest",
                "book_id": book_id, "http_status": result.get("status"),
                "latency_ms": result.get("latency_ms"), "worker_id": header(result, "X-Worker-Id"),
                "node_host": header(result, "X-Node-Host"), "error": result.get("error", ""),
            })
            stop_event.wait(args.interval_seconds)

    def index_traffic():
        while not stop_event.is_set():
            with data_lock:
                at_limit = index_attempt_count[0] >= args.max_index_updates
            if at_limit:
                stop_event.wait(args.interval_seconds)
                continue
            with data_lock:
                attempted = sorted(attempted_ids)
                ingested = set(ingested_ids)
                indexed = set(indexed_ids)
            for book_id in attempted:
                if book_id in ingested:
                    continue
                status_result = request(
                    "GET", f"{args.ingest_url.rstrip('/')}/ingest/status/{book_id}", timeout=5)
                status_body = status_result.get("body")
                if isinstance(status_body, dict) and status_body.get("status") == "available":
                    with data_lock:
                        ingested_ids.add(book_id)
                    ingested.add(book_id)
            candidates = sorted(ingested - indexed)
            if not candidates and indexed:
                candidates = sorted(indexed)
            if not candidates:
                stop_event.wait(args.interval_seconds)
                continue
            book_id = candidates[index_attempt_count[0] % len(candidates)]
            indexed_result = request(
                "POST", f"{args.index_url.rstrip('/')}/internal/index/update/{book_id}", timeout=15)
            with data_lock:
                index_attempt_count[0] += 1
                if indexed_result.get("status") == 200:
                    indexed_ids.add(book_id)
            observations.append({
                "timestamp": utc_now(), "phase": current_phase(), "operation": "index",
                "book_id": book_id, "http_status": indexed_result.get("status"),
                "latency_ms": indexed_result.get("latency_ms"),
                "worker_id": header(indexed_result, "X-Worker-Id"),
                "node_host": header(indexed_result, "X-Node-Host"),
                "error": indexed_result.get("error", ""),
            })
            stop_event.wait(args.interval_seconds)

    search_thread = threading.Thread(target=search_traffic, daemon=True)
    ingest_thread = threading.Thread(target=ingest_traffic, daemon=True)
    index_thread = threading.Thread(target=index_traffic, daemon=True)
    stopped_containers = []
    try:
        search_thread.start()
        ingest_thread.start()
        index_thread.start()
        time.sleep(args.warmup_seconds)
        set_phase("unavailable_window")
        for container in containers:
            stopped = subprocess.run(["docker", "stop", container], capture_output=True, text=True,
                                     timeout=45, check=False)
            if stopped.returncode != 0:
                raise RuntimeError(f"docker stop failed for {container}: {stopped.stderr.strip()}")
            stopped_containers.append(container)
        time.sleep(args.failure_seconds)
        set_phase("recovery")
        started = subprocess.run(["docker", "start"] + stopped_containers, capture_output=True, text=True,
                                 timeout=45, check=False)
        if started.returncode != 0:
            raise RuntimeError(f"docker start failed: {started.stderr.strip()}")
        stopped_containers = []
        time.sleep(args.recovery_seconds)
    finally:
        if stopped_containers:
            restored = subprocess.run(["docker", "start"] + stopped_containers, capture_output=True, text=True,
                                      timeout=45, check=False)
            if restored.returncode != 0:
                raise RuntimeError(f"Could not restore stopped containers: {restored.stderr.strip()}")
        set_phase("verification")
        stop_event.set()
        search_thread.join(timeout=10)
        ingest_thread.join(timeout=50)
        index_thread.join(timeout=50)

    for book_id in sorted(attempted_ids):
        query = urllib.parse.urlencode({"q": "idtermx" + base26_slug(book_id)})
        response = request("GET", args.gateway_url.rstrip("/") + "/search?" + query, timeout=10)
        body = response.get("body")
        results = body.get("results", []) if isinstance(body, dict) else []
        ids = [str(item.get("id")) for item in results if isinstance(item, dict)]
        found = str(book_id) in ids
        integrity_events.append({
            "book_id": book_id, "ingested": book_id in ingested_ids, "indexed": book_id in indexed_ids,
            "found_after_recovery": found, "duplicate_result_ids": len(ids) != len(set(ids)),
            "http_status": response.get("status"),
        })

    availability = []
    by_phase = {}
    for item in observations:
        by_phase.setdefault(item["phase"], []).append(item)
    for name in ("warmup", "unavailable_window", "recovery"):
        items = by_phase.get(name, [])
        search_items = [item for item in items if item["operation"] == "search"]
        statuses = [item["http_status"] for item in search_items]
        latencies = [item["latency_ms"] for item in search_items if item["latency_ms"] is not None]
        availability.append({
            "phase": name, "samples": len(search_items),
            "http_200": sum(1 for status in statuses if status == 200),
            "http_5xx_or_timeout": sum(1 for status in statuses if status is None or status >= 500),
            "other_status": sum(1 for status in statuses if status is not None and status < 500 and status != 200),
            "mean_latency_ms": sum(latencies) / len(latencies) if latencies else 0,
            "max_latency_ms": max(latencies, default=0),
        })

    write_json(output_dir / "chaos.json", {
        "run_id": run_id, "containers": containers, "availability": availability,
        "observations": observations, "integrity": integrity_events,
        "attempted_ids": sorted(attempted_ids),
        "ingested_ids": sorted(ingested_ids), "indexed_ids": sorted(indexed_ids),
    })
    write_csv(output_dir / "chaos-traffic.csv", observations, [
        "timestamp", "phase", "operation", "book_id", "http_status", "latency_ms",
        "worker_id", "node_host", "error",
    ])
    write_csv(output_dir / "chaos-availability.csv", availability, [
        "phase", "samples", "http_200", "http_5xx_or_timeout", "other_status",
        "mean_latency_ms", "max_latency_ms",
    ])
    write_csv(output_dir / "chaos-integrity.csv", integrity_events, [
        "book_id", "ingested", "indexed", "found_after_recovery", "duplicate_result_ids", "http_status",
    ])
    with open(output_dir / "chaos.md", "w", encoding="utf-8", newline="\n") as output:
        output.write(f"# Chaos experiment — {run_id}\n\n")
        output.write(f"- Explicitly stopped containers: `{', '.join(containers)}`\n")
        output.write("- Availability and integrity are recorded independently in the CSV outputs.\n\n")
        output.write("| Phase | Search requests | HTTP 200 | 5xx/timeouts | Mean ms | Max ms |\n")
        output.write("|---|---:|---:|---:|---:|---:|\n")
        for item in availability:
            output.write(f"| {item['phase']} | {item['samples']} | {item['http_200']} | "
                         f"{item['http_5xx_or_timeout']} | {item['mean_latency_ms']:.2f} | "
                         f"{item['max_latency_ms']:.2f} |\n")
    print(output_dir)


if __name__ == "__main__":
    main()
