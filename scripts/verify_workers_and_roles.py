#!/usr/bin/env python3
"""Verify worker attribution for crawl, indexing, search, and an in-place role change.

The JSON input contains operation-specific worker lists, for example:
{"ingest":[{"base_url":"http://node1:7000","book_id":1}],
 "index":[{"base_url":"http://node2:7000","book_id":1}],
 "search":[{"base_url":"http://node3:7000","query":"commonterm"}],
 "role_worker":{"base_url":"http://node3:7000"}}
"""

import argparse
import csv
import urllib.parse

from cluster_common import header, load_json, new_run_id, request, run_dir, utc_now, write_json


def operation(worker, task, method, path, payload=None):
    base_url = worker["base_url"].rstrip("/")
    request_id = "matrix-" + new_run_id()
    result = request(method, base_url + path, payload,
                     {"X-Request-Id": request_id}, timeout=worker.get("timeout", 60))
    body = result.get("body")
    task_id = body.get("task_id", "") if isinstance(body, dict) else ""
    return {
        "timestamp": utc_now(),
        "task": task,
        "worker_configured": worker.get("worker_id", ""),
        "target": base_url,
        "request_id": header(result, "X-Request-Id") or request_id,
        "task_id": task_id,
        "http_status": result.get("status"),
        "worker_id": header(result, "X-Worker-Id"),
        "node_host": header(result, "X-Node-Host"),
        "served_version": header(result, "X-Served-Version"),
        "latency_ms": result.get("latency_ms"),
        "body": body,
        "error": result.get("error", ""),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers-json", required=True, help="Path to operation-specific worker configuration")
    parser.add_argument("--roles", default="search", help="Temporary comma-separated roles to apply")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    run_id = args.run_id or new_run_id()
    output_dir = run_dir(run_id)
    config = load_json(args.workers_json)
    results = []

    for worker in config.get("ingest", []):
        book_id = int(worker["book_id"])
        results.append(operation(worker, "ingest", "POST",
                                 f"/ingest/{book_id}?wait=true"))
    for worker in config.get("index", []):
        book_id = int(worker["book_id"])
        results.append(operation(worker, "index", "POST",
                                 f"/internal/index/update/{book_id}"))
    for worker in config.get("search", []):
        query = urllib.parse.urlencode({"q": worker.get("query", "commonterm")})
        results.append(operation(worker, "search", "GET", "/search?" + query))

    role_change = None
    role_worker = config.get("role_worker")
    if role_worker:
        base_url = role_worker["base_url"].rstrip("/")
        current = request("GET", base_url + "/internal/roles")
        role_body = current.get("body")
        if current.get("status") != 200 or not isinstance(role_body, dict):
            raise RuntimeError(f"Could not read current roles from {base_url}: {current}")
        original_roles = role_body.get("active", [])
        desired_roles = sorted(item.strip() for item in args.roles.split(",") if item.strip())
        role_change = {"target": base_url, "before": original_roles, "requested": desired_roles}
        try:
            changed = request("POST", base_url + "/internal/roles", {"roles": desired_roles})
            observed = request("GET", base_url + "/internal/roles")
            role_change.update({"change_status": changed.get("status"),
                                "after": observed.get("body", {}).get("active")
                                if isinstance(observed.get("body"), dict) else None})
            if changed.get("status") != 200 or sorted(role_change["after"] or []) != desired_roles:
                raise RuntimeError(f"Role change was not applied in place: {role_change}")
        finally:
            restored = request("POST", base_url + "/internal/roles", {"roles": original_roles})
            role_change["restore_status"] = restored.get("status")
            if restored.get("status") != 200:
                raise RuntimeError(f"Could not restore the original roles: {role_change}")

    with open(output_dir / "worker-matrix.csv", "w", encoding="utf-8", newline="") as output:
        fields = ["timestamp", "task", "worker_configured", "target", "request_id", "task_id",
                  "http_status", "worker_id", "node_host", "served_version", "latency_ms", "error"]
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(results)
    write_json(output_dir / "worker-matrix.json", {
        "run_id": run_id,
        "operations": results,
        "role_change": role_change,
    })
    with open(output_dir / "worker-matrix.md", "w", encoding="utf-8", newline="\n") as output:
        output.write(f"# Worker task matrix — {run_id}\n\n")
        output.write("| Task | Configured worker | Worker ID | Node host | Version | HTTP | Request ID | Task ID |\n")
        output.write("|---|---|---|---|---:|---:|---|---|\n")
        for item in results:
            output.write("| {task} | {worker_configured} | {worker_id} | {node_host} | {served_version} | "
                         "{http_status} | {request_id} | {task_id} |\n".format(**item))
        if role_change:
            output.write("\n## Hot role change\n\n")
            output.write(f"- Before: `{role_change['before']}`\n")
            output.write(f"- Temporarily applied: `{role_change['requested']}`\n")
            output.write(f"- Observed without restart: `{role_change.get('after')}`\n")
            output.write(f"- Original roles restored (HTTP {role_change.get('restore_status')}): "
                         f"`{role_change['before']}`\n")
    print(output_dir)


if __name__ == "__main__":
    main()
