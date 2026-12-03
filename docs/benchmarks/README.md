# Cluster verification and benchmark tools

The verification and benchmark scripts use Python's standard library. Report generation also
requires Matplotlib 3.7 or newer. Raw results are written under
`docs/benchmarks/runs/<run_id>/`; these run directories are ignored by Git.

## Worker attribution and role change

Create a JSON input using operation-specific lists:

```json
{
  "ingest": [{"base_url": "http://192.168.1.101:7080", "worker_id": "worker-node1-a", "book_id": 41}],
  "index": [{"base_url": "http://192.168.1.102:7081", "worker_id": "worker-node2-a", "book_id": 41}],
  "search": [{"base_url": "http://192.168.1.103:7082", "worker_id": "worker-node3-a", "query": "commonterm"}],
  "role_worker": {"base_url": "http://192.168.1.103:7082"}
}
```

Run `python scripts/verify_workers_and_roles.py --workers-json workers.json`. Ingestion uses
the current worker API route `POST /ingest/{id}`; indexing uses
`POST /internal/index/update/{id}`. The script captures tracing headers and request/task IDs,
temporarily changes the selected worker's roles without restarting it, then restores its prior roles.
It writes JSON, CSV, and Markdown matrix outputs.

## Discovery lifecycle

Run `python scripts/verify_discovery_lifecycle.py --consul-url http://192.168.1.101:8500
--gateway-url http://192.168.1.101:7000 --duration-seconds 120` while starting a worker,
making a worker unready, and restoring it. The script samples the Consul health API and gateway
worker identity with UTC timestamps. `--toggle-worker <worker-url>` optionally removes and
restores the search role during the capture; it does not stop a container. Its event CSV reports
the requested and observed timestamps and measured Consul/gateway propagation durations.

## Deterministic corpus and benchmarks

Start a fixture server on a host reachable by crawler workers:

```text
python scripts/serve_benchmark_corpus.py --bind 0.0.0.0 --port 8090
```

Configure each crawler's `GUTENBERG_URL_TEMPLATE` as
`http://<fixture-host>:8090/%d`. The fixture includes a shared `commonterm` and a deterministic
book-specific `idtermx...` term. Each document has ten distinct body terms; pass
`--postings-per-book 10` when using this fixture.

Run `python scripts/run_benchmarks.py --design design-a --scaling-configuration baseline-2n
--ingest-url http://node1:7080 --index-url http://node2:7081
--gateway-url http://node1:7000`. Repeat for `design-b` and each scaling configuration
(`baseline-2n`, `3n`, `4n`, and `process-scaling`) to produce explicitly labelled runs. Defaults cover cumulative
corpus sizes 10, 25, 50, and 100 and 15-second sustained search windows at concurrency 1, 8,
and 16. After each baseline size it adds a fixed batch of ten documents by default to measure
incremental indexing as the experiment's index grows; override this with `--incremental-batch-size`.
The script separately measures ingestion-to-durable confirmation, explicit indexing,
per-book index freshness through Nginx, search latency percentiles/error rate, and (when
`--containers` is supplied) concurrent Docker CPU, working-set, network, and block I/O samples.
Docker stats use the configured local Docker context and do not use `docker exec`.

## Controlled chaos experiment

The experiment requires explicit `--confirm-disruption` and one or two comma-separated Docker
container names. It runs search plus ingestion/indexing traffic, stops only those named
containers for the bounded failure window, and attempts to restart them in a `finally` block:

```text
python scripts/run_chaos_experiment.py --gateway-url http://node1:7000 \
  --ingest-url http://node1:7080 --index-url http://node2:7081 \
  --containers stage3-worker-1 --confirm-disruption
```

Use the correct container names and Docker context for the target lab. The script writes
availability/latency by phase separately from the ingested/indexed ID reconciliation and
post-recovery search checks. `--ready-urls` samples worker readiness during the experiment;
`--max-ingest-books` and `--max-index-updates` bound write load. It is an operator-invoked
experiment; it does not run automatically.
