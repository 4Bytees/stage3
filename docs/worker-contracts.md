# Worker contracts

A single `worker.jar` runs crawler, indexer, and search roles. Role selection is controlled by
`ROLES` at startup and can also be changed at runtime through the internal role-assignment API.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `NODE_ID` | hostname | Cluster node identifier used by coordination, the task ledger, and `/whoami` |
| `WORKER_ID` | `NODE_ID` | Stable worker instance identifier returned in `X-Worker-Id` |
| `NODE_HOST` | detected node address | Hostname or address returned in `X-Node-Host` |
| `ROLES` | `crawl,index,search` | Initial roles. Unknown role names fail startup |
| `PORT` | 7000 | Worker HTTP port |
| `ACTIVEMQ_URL` | `tcp://localhost:61616` | ActiveMQ broker URL (`alwaysSyncSend=true`) |
| `JMS_SEND_TIMEOUT_MS` / `JMS_CLOSE_TIMEOUT_MS` | 5000 / 3000 | Bounded ActiveMQ producer send and socket close timeouts |
| `HZ_CLUSTER_NAME` | `stage3` | Hazelcast cluster name |
| `HZ_MEMBERS` | empty | Comma-separated TCP/IP seeds (`host[:port]`) |
| `HZ_PORT` / `HZ_PORT_AUTO_INCREMENT` | 5701 / false | Member port and optional local port increment |
| `HZ_INTERFACE`, `HZ_PUBLIC_ADDRESS` | empty | Network interface and advertised address |
| `HZ_BACKUP_COUNT` | 1 | Synchronous Hazelcast backups for coordination maps |
| `HZ_HEARTBEAT_SECONDS` / `HZ_MAX_NO_HEARTBEAT_SECONDS` | 2 / 15 | Member failure detection timing |
| `HZ_CP_MEMBER_COUNT` | 0 | AP mode (`0`, default for all deployments). If enabled, must be an odd integer `>= 3` (`3`, `5`, `7`, ...) |
| `DOCUMENT_STORE` | `hazelcast` | `hazelcast` for distributed documents or `file` for local `DATALAKE_PATH` |
| `INDEX_BACKEND` | `local-sqlite` | `local-sqlite` (Design A) or `hazelcast` (Design B) |
| `HZ_INDEX_BACKUP_COUNT` | `HZ_BACKUP_COUNT` (1) | Synchronous backups for Design B index maps; must be at least one |
| `HZ_INDEX_MIN_MEMBERS` | 1 | Minimum Hazelcast members required by Design B readiness |
| `HZ_INDEX_REQUIRE_CLUSTER_SAFE` | true | Require the Hazelcast cluster to be partition-safe |
| `HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS` | true | Keep Design B unready after unrecovered critical partition loss |
| `HZ_INDEX_MAP_PREFIX` | `hz-idx` | Prefix for Design B distributed index maps |
| `SQLITE_DB_PATH` / `SQLITE_READ_POOL` | `./data/index.db` / 4 | Local SQLite file and read-only connection pool |
| `READY_VERSION_TOLERANCE` | 0 | Maximum allowed version lag for strict readiness |
| `GUTENBERG_URL_TEMPLATE` | Gutenberg URL | Download URL template containing `%d` |
| `CRAWL_LEASE_MS` / `CRAWL_MAX_ATTEMPTS` | 120000 / 3 | Crawl task lease and retry limit |
| `TRACE_SEARCH` | false | Record each `/search` request in the task ledger |
| `CONSUL_ENABLED` | false | Register this worker with the local Consul agent |
| `CONSUL_HOST` / `CONSUL_PORT` | `localhost` / 8500 | Consul agent address |
| `ADVERTISE_HOST` / `ADVERTISE_PORT` | node address / `PORT` | Address Consul uses for the worker and `/ready` check |
| `SNAPSHOT_ADVERTISE_HOST` | `ADVERTISE_HOST` | Physical host/IP announced for Design A snapshot downloads |
| `SNAPSHOT_ADVERTISE_PORT` | `ADVERTISE_PORT` | Reachable HTTP port announced for Design A snapshots |
| `JAVA_TOOL_OPTIONS` | `-Dfile.encoding=UTF-8 -Xmx512m` | Standard JVM flags read directly by `ENTRYPOINT ["java", "-jar", "/app/app.jar"]` |

## HTTP endpoints

| Method and route | Role | Contract |
|---|---|---|
| `POST /ingest/{id}` | crawl | `202` queued / `200` downloaded & published (`published: true`); `503` with `status: "publish_pending"` and `published: false` if stored while broker unavailable; `400` invalid ID; `503` role disabled or storage error |
| `GET /ingest/status/{id}`, `/ingest/list`, `/ingest/tasks` | crawl | Document (`status` + `published`) and crawl queue status |
| `GET /search?q=`, `/search/filters`, `/books/{id}` | search | Search (Unicode `Locale.ROOT` literal author matching, exact `total` even when `offset >= total` or `limit == 0`), facets, and book lookup (`400` on invalid or non-positive ID) |
| `POST /internal/index/update/{id}`, `POST /internal/index/rebuild`, `GET /internal/index/status` | index | Internal indexing operations with sanitized `500`/`503` error contracts |
| `GET /internal/snapshot/{version}` | all (Design A) | Streams versioned SQLite snapshot file |
| `GET /health` | all | Liveness only |
| `GET /ready` | search | `200` only when search is active, coordination and index are healthy, storage is readable, and local index meets published version within tolerance; otherwise `503` with JSON reasons |
| `GET /whoami` | all | Worker identity, roles, backend, index version, ledger, and cluster |
| `GET /internal/roles`, `POST/PUT /internal/roles` | all | Change local roles or assign roles to another `NODE_ID` without restarting |
| `GET /internal/index/partitions` | all (Design B) | Design B partition, lookup, rebalance, and backup diagnostics |
| `GET /internal/diagnostics/cluster` | all (A & B) | Active cluster members, roles, crawl queue, and (for Design B) primary/backup partition distribution and CP member status |
| `GET /internal/cluster` | all | Cluster members |
| `GET /internal/ledger`, `/internal/ledger/matrix` | all | Per-node task execution evidence |

All worker responses include `X-Worker-Id` and `X-Node-Host`. Search and index responses also include
`X-Served-Version`. All storage failures raise `StorageException` and map to sanitized JSON `503`
(`500` for unexpected errors, never leaking internal exception text). The public Nginx gateway
exposes only `GET /search`, `GET /books/{id}`, `GET /search/filters`, and `GET /gateway/health`;
`/internal*`, `/ingest*`, `/index*`, `/ready`, and `/metrics` return `403`. See
[the gateway contract](../deploy/gateway/README.md).

## Coordination model

* **Crawl queue**: `IMap<bookId, CrawlTask>`. Enqueue uses `putIfAbsent`; claims use compare-and-set
  state transitions with a lease so another worker can retry after expiry.
* **Documents**: `DocumentStore`, backed either by replicated Hazelcast maps or local files. Storage
  I/O errors throw `StorageException` instead of returning empty results.
* **Events**: synchronous ActiveMQ sends (`alwaysSyncSend=true` + bounded send/close timeouts).
  Each `BookDownloadedConsumer` thread maintains an independent JMS connection with bounded
  exponential backoff (`1s` → `30s`) so one consumer failure never tears down sibling threads.
* **Index writer**: a distributed writer lock and a CAS-based logical version counter.
* **Task ledger**: bounded `IMap<taskId, LedgerEntry>` recording the node and task type.

## Design A and Design B

The `IndexBackendFactory` SPI is loaded through `ServiceLoader`, Design A snapshot lifecycle wiring
is decoupled behind `SnapshotSupport` (`SqliteSnapshotBootstrapper`), and Design B cluster/partition
diagnostics are decoupled behind `ClusterDiagnosticsSupport` (`HazelcastIndexDiagnostics`), leaving
`worker` completely free of concrete index-backend imports. Design A gives
each node a local SQLite copy; indexers publish versioned snapshots and search workers download
(via `DeadlineHttpClient` with full-body cancellation), verify SHA-256, and apply them atomically.
Design B stores postings, books, book-term relationships, and facets in partitioned Hazelcast
`IMap`s with synchronous backups.

On physical Design A deployments, every index worker announces snapshots using
`http://<SNAPSHOT_ADVERTISE_HOST>:<SNAPSHOT_ADVERTISE_PORT>/internal/snapshot/<version>`.
Set these values to routable node addresses; container DNS names are only suitable for a
single-host Compose network.
