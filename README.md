# Stage 3 — Distributed Search Engine

Stage 3 compares two distributed index architectures for the 4Bytees search engine. The
implementation uses Java 17, a single role-configurable worker application, Hazelcast for
coordination, ActiveMQ for asynchronous work, and Consul plus Consul Template and Nginx for
search-worker discovery and public routing.

## Prerequisites

| Tool | Required version |
|---|---|
| Java | 17 (the Maven compiler target is `release 17`) |
| Maven | 3.9 or newer |
| Docker Engine | 24.0 or newer |
| Docker Compose | v2.20 or newer (`docker compose`, not legacy `docker-compose`) |
| Python | 3.10 or newer |
| Matplotlib | 3.7 or newer, only for report artifact generation |

The worker image is built from `maven:3.9.6-eclipse-temurin-17` and runs on
`eclipse-temurin:17-jre-jammy`. Project dependency versions are pinned in the root POM and
container image tags. Verify the installed tools with `java -version`, `mvn -version`,
`docker version`, `docker compose version`, and `python --version`.

Build and run the automated tests from the repository root:

```text
mvn clean test
```

## Architecture

### Design A — Local Versioned SQLite Snapshots

Each search worker serves queries from its own local SQLite index. Index workers build an index
and publish versioned SQLite snapshots through their worker HTTP endpoint. The published version
and snapshot URL are coordinated through Hazelcast; a search worker downloads and applies the
snapshot before reporting itself ready. SQLite files are local to workers and are not shared
between physical hosts. Set `SNAPSHOT_ADVERTISE_HOST` and `SNAPSHOT_ADVERTISE_PORT` to a physical
address reachable by all search workers.

### Design B — Distributed Partitioned Hazelcast In-Memory Index

Index maps hold postings, book data, book-term relationships, and facets across Hazelcast
members. Hazelcast partitions map entries and stores synchronous backups according to
`HZ_INDEX_BACKUP_COUNT` (one backup in the supplied cluster examples). Each worker receiving an
HTTP search request executes its search handler, which reads the distributed maps; partition
operations are served by Hazelcast partition owners. This design does not use a worker-side
`IExecutorService` to dispatch the whole search request.

### Interchangeable workers and discovery

One `worker.jar` supports `crawl`, `index`, and `search` roles. `ROLES` selects roles at startup;
the internal `POST /internal/roles` endpoint updates a worker's active roles without rebuilding
or restarting it. `WORKER_ID` and `NODE_HOST` identify each instance in response headers and
task evidence.

When `CONSUL_ENABLED=true`, a worker registers itself with the Consul HTTP API and advertises a
`/ready` HTTP check. Consul Template renders Nginx's `search_backend` only from passing
`search-worker` instances. The public gateway on port `7000` exposes only:

| Public route | Backend route / behavior |
|---|---|
| `GET /search` | Forwarded unchanged to a ready search worker |
| `GET /books/{id}` | Forwarded unchanged to a ready search worker |
| `GET /search/filters` | Forwarded unchanged to a ready search worker |
| `GET /gateway/health` | Served by Nginx; reports gateway liveness |
| `/internal/*`, `/ready`, `/metrics` | Explicitly denied with `403`; never proxied |
| Every other route | `404` |

The gateway preserves `X-Worker-Id`, `X-Node-Host`, and `X-Served-Version` in forwarded
responses. Direct worker and Consul endpoints are for trusted cluster traffic only.

## Tool configuration

| Component | Pinned version / setting | Purpose |
|---|---|---|
| Hazelcast | `5.3.6`; `HZ_BACKUP_COUNT=1`; `HZ_CP_MEMBER_COUNT=3` in physical examples | Cluster coordination and Design B distributed index |
| ActiveMQ Classic | `5.18.3`; TCP `61616` | Durable asynchronous crawl/index events |
| SQLite JDBC | `3.45.1.0` | Per-worker Design A index |
| Consul | `1.17.3` | Worker registration and `/ready` health checks |
| Consul Template | `0.39.1` | Render the healthy Nginx search upstream |
| Nginx | `1.27-alpine` | Public gateway on TCP `7000` |
| Deterministic corpus | Python standard library; TCP `8090` | Reproducible Gutenberg-compatible fixture data |

The cluster Compose examples set `HZ_CP_MEMBER_COUNT=3`. Design B uses
`HZ_INDEX_BACKUP_COUNT=1`; increasing this to `2` trades additional memory for an extra
synchronous index backup. Design A's Hazelcast map backups do not replicate its local SQLite
files.

## Deploying on the laboratory machines

See [`deploy/cluster/README.md`](deploy/cluster/README.md) for the firewall matrix and full
configuration requirements. The example addresses `192.168.1.101`–`192.168.1.104` are
documentation values; replace them consistently with the actual laboratory addresses before
starting the cluster.

1. Build the repository on each host (Java 17 and Maven 3.9+ required): `mvn clean package`.
2. Select `deploy/cluster/design-a/` or `deploy/cluster/design-b/`.
3. Configure that host's `.env.nodeN.example` values: `NODE_HOST`, `WORKER_ID`,
   `ADVERTISE_HOST`, `ADVERTISE_PORT`, `HZ_MEMBERS`, `HZ_PUBLIC_ADDRESS`, `ACTIVEMQ_URL`,
   `CONSUL_HOST`, `ROLES`, and the Hazelcast backup/CP settings. For Design A also configure
   `SNAPSHOT_ADVERTISE_HOST`, `SNAPSHOT_ADVERTISE_PORT`, and `READY_VERSION_TOLERANCE`.
4. On node 1, start the coordinator profile from the selected design directory:
   `docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d`.
5. On each of nodes 2, 3, and 4, start its worker profile:
   `docker compose --env-file .env.nodeN.example -f docker-compose.worker.yml up --build -d`.
   Replace `N` with the local node number and run only that host's command.
6. Confirm worker readiness directly at `http://<node-host>:<worker-port>/ready`, then confirm
   the gateway at `http://<node1-host>:7000/gateway/health`.
7. Start the deterministic corpus fixture on a host reachable by crawler workers:
   `python scripts/serve_benchmark_corpus.py --bind 0.0.0.0 --port 8090`. Configure worker
   `GUTENBERG_URL_TEMPLATE` as `http://<fixture-host>:8090/%d`.

The supplied Consul `-dev` profile is for a trusted laboratory network, not production. The
cluster Compose profiles and all required physical ports are documented in the cluster guide.

## Reproducible verification and experiments

All scripts save raw evidence below `docs/benchmarks/runs/<run_id>/`. The run directory is
git-ignored so experiment data does not become an accidental source commit.

### (a) Node × task matrix and in-place role change

Edit [`docs/benchmarks/workers.example.json`](docs/benchmarks/workers.example.json) to use the
worker URLs and an available fixture book ID, then run:

```text
python scripts/verify_workers_and_roles.py --workers-json docs/benchmarks/workers.example.json
```

The script invokes ingestion, indexing, and search on the configured workers, records tracing
headers and request/task evidence IDs, changes a worker's roles without restarting it, then
restores its original roles. It writes JSON, CSV, and Markdown evidence.

### (b) Discovery and readiness lifecycle

Start the lifecycle monitor while registering, making unready, stopping, and recovering a
search worker:

```text
python scripts/verify_discovery_lifecycle.py --consul-url http://192.168.1.101:8500 --gateway-url http://192.168.1.101:7000 --duration-seconds 120 --toggle-worker http://192.168.1.103:7082
```

The output contains UTC observations and Consul/Nginx propagation durations. The optional
`--toggle-worker` path demonstrates role-based readiness changes without stopping a process;
stop/recovery observations require coordinating the monitor with the operator's deployment
actions.

### (c) Comparative benchmarks

Start the fixture server as described above. Run once for each design and scaling configuration;
the labels are stored in the artifacts so the report generator can compare like-for-like runs.
Example for Design A, baseline two nodes:

```text
python scripts/run_benchmarks.py --design design-a --scaling-configuration baseline-2n --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 --gateway-url http://192.168.1.101:7000 --containers stage3-worker-1,stage3-worker-2
```

Repeat with `--design design-b` and with `--scaling-configuration 3n`, `4n`, and
`process-scaling` for the corresponding laboratory topology. The defaults use deterministic
corpus tiers of 10, 25, 50, and 100 books; a fixed ten-book incremental batch; a warm-up; and
15-second sustained search windows at concurrency 1, 8, and 16. Index throughput, estimated
postings throughput, freshness, search percentiles, errors, and concurrent Docker resource
samples are stored separately. `--containers` uses the selected Docker context and does not
include `docker exec` time.

### (d) Bounded chaos experiment

This command deliberately stops only the named Docker containers. Check the Docker context and
obtain authorization before using `--confirm-disruption`:

```text
python scripts/run_chaos_experiment.py --gateway-url http://192.168.1.101:7000 --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 --containers stage3-worker-2 --ready-urls http://192.168.1.102:7081 --failure-seconds 20 --recovery-seconds 20 --confirm-disruption
```

Pass one or two exact container names; for a second simultaneous-node scenario, pass both
comma-separated names. The script runs bounded search and ingest/index traffic, attempts to
restore stopped containers even after an error, and records availability phases separately
from the ingested/indexed ID reconciliation and duplicate checks.

### (e) Generate report figures and tables

Install Matplotlib once, after Python 3.10+ is available:

```text
python -m pip install "matplotlib>=3.7"
python scripts/generate_report_artifacts.py
```

The generator reads the JSON/CSV run artifacts and writes four 300-DPI PNG figures and three
LaTeX tables under `report/generated/`. To test the pipeline without laboratory measurements,
run `python scripts/generate_report_artifacts.py --mock-sample`; synthetic sample data must not
be presented as experimental results.

## Mapping run IDs to report artifacts

| Artifact | Evidence used | Report output |
|---|---|---|
| Node × task | `worker-matrix.json` / `.csv` | `table_node_task_matrix.tex` |
| Search scaling and latency | `benchmark.json`, `search-summary.csv` | `fig_scaling_throughput_latency.png` |
| Index throughput and freshness | `benchmark.json`, `ingestion-indexing.csv`, `freshness.csv` | `fig_indexing_and_freshness.png`, `table_benchmark_comparison.tex` |
| Resource footprint | `benchmark.json`, `resources.csv` | `fig_resource_footprint.png` |
| Failure timeline | `chaos.json`, `chaos-traffic.csv`, `discovery-lifecycle.json` | `fig_chaos_timeline.png` |
| Availability and integrity | `chaos.json`, `chaos-availability.csv`, `chaos-integrity.csv` | `table_chaos_integrity.tex` |

Include each experiment's `run_id` and the relevant UTC timestamps when citing results in the
report. Raw run folders are intentionally ignored by Git; archive the evidence separately for
submission if required.

## Technical report and demonstration

The six-section LaTeX report template is [`report/main.tex`](report/main.tex). Generate current
figures and tables before compiling so `\input{}` and `\includegraphics{}` resolve.

Demo video: [[Stage 3] Search Engine Project 4Bytees (ULPGC)](https://www.youtube.com/watch?v=REPLACE_WITH_VIDEO_ID) —
replace the placeholder with the published video URL before submission.
