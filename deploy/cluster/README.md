# Multi-host Docker Compose profiles

The profiles run on separate physical Docker hosts. Replace the documentation-range addresses
in the `.env.node*.example` files with the real routable IPv4 addresses before starting the
cluster. Build the repository on each host so the local Compose files can build `worker.jar`.

## Ports and topology

Node 1 runs the Consul agent, ActiveMQ, gateway, and one worker. The public gateway listens on
TCP `7000`; worker HTTP ports are `7080`–`7083` (one distinct port per physical host). Every
Hazelcast member listens on TCP `5701`. Permit only the required source/destination pairs in
the lab firewall:

| Port(s) | Protocol | Purpose | Required reachability |
|---|---|---|---|
| `7000` | TCP | Public Nginx gateway | Clients to node 1 |
| `7080`–`7083` | TCP | Worker HTTP, readiness, and Design A snapshots | Consul and peer workers to each advertised worker |
| `5701` (or configured `HZ_PORT`) | TCP | Hazelcast member and TCP/IP discovery | Every Hazelcast member to every other member |
| `61616` | TCP | ActiveMQ broker | Workers to node 1 |
| `8500` | TCP | Consul HTTP API and health checks | Workers and gateway to node 1; restrict to trusted hosts |
| `8300` | TCP/UDP | Consul server RPC (multi-server deployments only) | Consul servers to Consul servers |
| `8301` | TCP/UDP | Consul LAN gossip | Consul agents to Consul agents |
| `8090` | TCP | Deterministic corpus fixture server | Crawler workers to the fixture host |
| `8161` | TCP | ActiveMQ administration console (optional) | Administrators only; do not expose publicly |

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

From the chosen design directory, use the node 1 Compose profile:

```text
docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d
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
