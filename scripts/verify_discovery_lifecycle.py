#!/usr/bin/env python3
"""Record Consul passing instances and Nginx routing while discovery changes.

Run this monitor while starting/stopping or recovering a worker. Optional --toggle-worker
uses the internal role API to remove and restore the search role without restarting it.
"""

import argparse
import time
import urllib.parse

from cluster_common import header, new_run_id, request, run_dir, utc_now, write_csv, write_json


def consul_services(base_url):
    result = request("GET", base_url.rstrip("/") + "/v1/health/service/search-worker")
    if result.get("status") != 200 or not isinstance(result.get("body"), list):
        return result, []
    services = []
    for item in result["body"]:
        service = item.get("Service", {})
        checks = item.get("Checks", [])
        services.append({
            "id": service.get("ID", ""),
            "address": service.get("Address", ""),
            "port": service.get("Port"),
            "passing": all(check.get("Status") == "passing" for check in checks),
            "checks": [check.get("Status", "unknown") for check in checks],
        })
    return result, services


def toggle_roles(base_url, roles):
    result = request("POST", base_url.rstrip("/") + "/internal/roles", {"roles": roles})
    if result.get("status") != 200:
        raise RuntimeError(f"Role update failed for {base_url}: {result}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--consul-url", required=True, help="Consul HTTP API base URL")
    parser.add_argument("--gateway-url", required=True, help="Public gateway base URL")
    parser.add_argument("--duration-seconds", type=int, default=120)
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    parser.add_argument("--query", default="commonterm")
    parser.add_argument("--toggle-worker", help="Worker base URL to temporarily remove/re-enable search role")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    run_id = args.run_id or new_run_id()
    output_dir = run_dir(run_id)
    original_roles = None
    toggle_url = args.toggle_worker.rstrip("/") if args.toggle_worker else None
    toggle_worker_id = None
    if toggle_url:
        result = request("GET", toggle_url + "/internal/roles")
        if result.get("status") != 200 or not isinstance(result.get("body"), dict):
            raise RuntimeError(f"Could not inspect worker roles: {result}")
        original_roles = result["body"].get("active", [])
        if "search" not in original_roles:
            raise RuntimeError("The toggle worker must have search active before the lifecycle experiment")
        whoami = request("GET", toggle_url + "/whoami")
        if whoami.get("status") != 200 or not isinstance(whoami.get("body"), dict):
            raise RuntimeError(f"Could not inspect worker identity: {whoami}")
        toggle_worker_id = whoami["body"].get("workerId")

    observations = []
    lifecycle_events = []
    toggled_off = False
    toggle_stage = 0
    toggle_off_at = max(1.0, min(args.duration_seconds / 3.0, 5.0))
    toggle_on_at = min(args.duration_seconds - 1.0, toggle_off_at + max(3.0, args.duration_seconds / 6.0))
    try:
        started = time.monotonic()
        deadline = time.monotonic() + max(1, args.duration_seconds)
        previous_ids = set()
        previous_gateway_worker = None
        active_event = None
        gateway_target_seen = False
        while time.monotonic() < deadline:
            elapsed = time.monotonic() - started
            if toggle_url and toggle_stage == 0 and elapsed >= toggle_off_at:
                toggle_roles(toggle_url, [role for role in original_roles if role != "search"])
                toggled_off = True
                toggle_stage = 1
                active_event = {
                    "event": "search_role_disabled", "requested_at": utc_now(),
                    "started_monotonic": time.monotonic(), "worker_id": toggle_worker_id,
                }
                lifecycle_events.append(active_event)
            elif toggle_url and toggle_stage == 1 and elapsed >= toggle_on_at:
                toggle_roles(toggle_url, original_roles)
                toggled_off = False
                toggle_stage = 2
                active_event = {
                    "event": "search_role_restored", "requested_at": utc_now(),
                    "started_monotonic": time.monotonic(), "worker_id": toggle_worker_id,
                }
                lifecycle_events.append(active_event)
            observed_at = utc_now()
            consul_result, services = consul_services(args.consul_url)
            query = urllib.parse.urlencode({"q": args.query})
            gateway_result = request("GET", args.gateway_url.rstrip("/") + "/search?" + query)
            service_ids = sorted(service["id"] for service in services if service["passing"])
            gateway_worker = header(gateway_result, "X-Worker-Id")
            service_condition = False
            gateway_condition = False
            if active_event:
                if active_event["event"] == "search_role_disabled":
                    service_condition = toggle_worker_id not in service_ids
                    gateway_condition = gateway_target_seen and gateway_worker != toggle_worker_id
                else:
                    service_condition = toggle_worker_id in service_ids
                    gateway_condition = gateway_worker == toggle_worker_id
            if active_event and "consul_propagation_ms" not in active_event and service_condition:
                active_event["consul_observed_at"] = observed_at
                active_event["consul_propagation_ms"] = (
                    time.monotonic() - active_event["started_monotonic"]) * 1000.0
            if active_event and "gateway_propagation_ms" not in active_event and gateway_condition:
                active_event["gateway_observed_at"] = observed_at
                active_event["gateway_propagation_ms"] = (
                    time.monotonic() - active_event["started_monotonic"]) * 1000.0
            if gateway_worker == toggle_worker_id:
                gateway_target_seen = True
            event_snapshot = {key: value for key, value in active_event.items()
                              if key != "started_monotonic"} if active_event else None
            observations.append({
                "timestamp": observed_at,
                "consul_http_status": consul_result.get("status"),
                "services": services,
                "passing_service_ids": service_ids,
                "gateway_http_status": gateway_result.get("status"),
                "gateway_worker_id": gateway_worker,
                "gateway_node_host": header(gateway_result, "X-Node-Host"),
                "gateway_served_version": header(gateway_result, "X-Served-Version"),
                "gateway_latency_ms": gateway_result.get("latency_ms"),
                "gateway_error": gateway_result.get("error", ""),
                "service_set_changed": service_ids != previous_ids,
                "gateway_worker_changed": gateway_worker != previous_gateway_worker,
                "toggle_event": event_snapshot,
            })
            previous_ids = set(service_ids)
            previous_gateway_worker = gateway_worker
            time.sleep(max(0.05, args.interval_seconds))
    finally:
        if toggle_url and original_roles is not None and toggled_off:
            toggle_roles(toggle_url, original_roles)

    for event in lifecycle_events:
        event.pop("started_monotonic", None)
    write_json(output_dir / "discovery-lifecycle.json", {
        "run_id": run_id, "observations": observations, "lifecycle_events": lifecycle_events,
    })
    write_csv(output_dir / "discovery-lifecycle.csv", observations, [
        "timestamp", "consul_http_status", "passing_service_ids", "gateway_http_status",
        "gateway_worker_id", "gateway_node_host", "gateway_served_version", "gateway_latency_ms",
        "gateway_error", "service_set_changed", "gateway_worker_changed",
    ])
    write_csv(output_dir / "discovery-events.csv", lifecycle_events, [
        "event", "worker_id", "requested_at", "consul_observed_at", "consul_propagation_ms",
        "gateway_observed_at", "gateway_propagation_ms",
    ])
    with open(output_dir / "discovery-lifecycle.md", "w", encoding="utf-8", newline="\n") as output:
        output.write(f"# Discovery lifecycle — {run_id}\n\n")
        output.write(f"- Samples: {len(observations)}\n")
        output.write("- Each sample contains a UTC timestamp, Consul health state, and the worker selected by Nginx.\n")
        output.write("- Optional in-process role toggles record exact requested and observed timestamps plus "
                     "Consul/gateway propagation durations.\n")
        output.write("- Start a worker, make it unready, and recover it during the observation window to measure propagation.\n")
        if toggle_url:
            output.write(f"- Search role toggled on `{toggle_url}` and restored to `{original_roles}`.\n")
    print(output_dir)


if __name__ == "__main__":
    main()
