# Multi-host Docker Compose profiles

The profiles run on separate physical Docker hosts. Replace the documentation-range addresses
in the `.env.node*.example` files with the real routable IPv4 addresses before starting the
cluster. Build the repository on each host so the local Compose files can build `worker.jar`.

## Ports and topology

Node 1 runs the Consul agent, ActiveMQ, gateway, one worker, and (optionally, via `--profile ui`)
the public webapp. All services on node 1 share Docker Compose's default bridge network (never
`network_mode: host`), so `webapp` resolves `http://gateway:80` and `gateway` resolves
`consul:8500` over internal Compose DNS, while worker-to-worker, Consul health checks, ActiveMQ,
and Design A snapshot traffic traverse physical LAN IPv4 addresses.

The public gateway listens on TCP `7000` (and optional webapp UI on TCP `3000`); worker HTTP ports
are `7080`–`7083` (one distinct port per physical host). Every Hazelcast member listens on TCP
`5701` (`HZ_PORT_AUTO_INCREMENT=false`). Permit only the required source/destination pairs in the
lab firewall:

| Port(s) | Protocol | Direction (Source → Destination) | Purpose |
|---|---|---|---|
| `7000` | TCP | Clients / browser → `node1` | Public Nginx gateway (`/search`, `/search/filters`, `/books/{id}`, `/gateway/health`) |
| `3000` | TCP | Clients / browser → `node1` | Optional Webapp UI (`--profile ui`; proxies strict `/api/*` allowlist to `gateway:80`) |
| `7080`–`7083` | TCP | `node1` (Consul + gateway) → `node1..node4`; `node3..node4` → `node1..node2` (Design A snapshots); operators → `node1..node4` | Worker HTTP API, `/ready` health checks, and Design A SQLite snapshot downloads |
| `5701` (`HZ_PORT`) | TCP | `node1..node4` ↔ `node1..node4` (full mesh) | Hazelcast member TCP/IP discovery, coordination maps, and Design B partitioned index |
| `61616` | TCP | `node1..node4` → `node1` | ActiveMQ Classic OpenWire broker |
| `8500` | TCP | `node1..node4` → `node1` (trusted lab hosts only) | Consul HTTP API for worker registration and health checks |
| `8090` | TCP | `node1..node2` (crawlers) → fixture host | Deterministic Java corpus fixture server (`corpus-server`) |
| `8161` | TCP | Lab administrators → `node1` (optional) | ActiveMQ web console; do not expose publicly |
| `8300`, `8301` | TCP/UDP | Consul servers/agents only (multi-server setups) | Consul server RPC (`8300`) and LAN gossip (`8301`) |

> **Linux host firewall note (`node1`):** Because `node1`'s worker container connects to
> `ACTIVEMQ_URL` and `CONSUL_HOST` using `node1`'s physical LAN IP (`192.168.1.101:61616` and
> `:8500`), if `ufw` or `firewalld` is enabled on `node1`, allow inbound traffic to `61616`,
> `8500`, and `7080` from both `node2..node4` and the local Docker bridge subnet (`docker0`/`br-*`).

The supplied single-host Consul `-dev` profile uses the HTTP API on `8500`; ports `8300` and
`8301` are listed for deployments that replace it with multi-agent Consul servers. Do not expose
Consul server RPC or gossip ports outside the trusted cluster network.

`HZ_MEMBERS` must contain the same comma-separated physical `IP:5701` addresses on every node.
`HZ_PUBLIC_ADDRESS` is each local worker's own physical `IP:5701`. `ACTIVEMQ_URL` and
`CONSUL_HOST` point to node 1. Consul's HTTP check uses each worker's advertised physical
address and port, so it never depends on container DNS.

Design A workers use independent local SQLite files. Index workers advertise versioned snapshots
with `SNAPSHOT_ADVERTISE_HOST` and `SNAPSHOT_ADVERTISE_PORT`; use each indexer's actual physical
IP and reachable worker HTTP port. No host-shared volume is required. Search workers download
the snapshot directly from the announcing indexer.

## Start node 1

From the chosen design directory, use the node 1 Compose profile (excludes the UI container by
default so benchmark and chaos resource footprints remain clean):

```text
docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d
```

To include the optional public search UI on `http://<node1-ip>:3000`, enable the `ui` profile:

```text
docker compose --env-file .env.node1.example -f docker-compose.node1.yml --profile ui up --build -d
```

## Start nodes 2, 3, and 4

Run the same worker profile independently on each physical host, using that host's matching
environment file:

```text
docker compose --env-file .env.node2.example -f docker-compose.worker.yml up --build -d
docker compose --env-file .env.node3.example -f docker-compose.worker.yml up --build -d
docker compose --env-file .env.node4.example -f docker-compose.worker.yml up --build -d
```

Run only the command corresponding to the local host. The example files use
`192.168.1.101` through `192.168.1.104`; edit all addresses consistently for the lab network.
All example nodes configure `HZ_CP_MEMBER_COUNT=0` because coordination and Design B indexing
use AP data structures (`IMap` with synchronous backups) and do not depend on Hazelcast's CP
Subsystem. This guarantees safe scaling from 2 nodes (`baseline-2n`) up to 4 nodes and clean
failover without CP quorum stalls. If CP is explicitly enabled in custom experiments, Hazelcast
requires an odd member count of at least `3` (`3`, `5`, `7`, ...); any other positive value fails
fast at startup. Design B uses `HZ_BACKUP_COUNT=1` and `HZ_INDEX_BACKUP_COUNT=1`: each index
partition has one synchronous backup. Setting the index backup count to `2` is an available
durability/capacity trade-off but requires more memory and cluster capacity. Design A also uses
one backup for Hazelcast coordination maps; this does not replicate the local SQLite file itself.

Use `docker compose ... down` on each host to stop its profile. Keep the node 1 Consul and
ActiveMQ services available while other workers are expected to register and process events.
These Consul `-dev` profiles and published management ports are intended for a trusted lab
network, not an Internet-facing production deployment.
