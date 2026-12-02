# Multi-host Docker Compose profiles

The profiles run on separate physical Docker hosts. Replace the documentation-range addresses
in the `.env.node*.example` files with the real routable IPv4 addresses before starting the
cluster. Build the repository on each host so the local Compose files can build `worker.jar`.

## Ports and topology

Node 1 runs the Consul agent, ActiveMQ, gateway, and one worker. The public gateway listens on
TCP `7000`; the node 1 worker uses `7001` to avoid a port collision. Nodes 2–4 run the worker
profile and normally listen on `7000`. Every worker exposes Hazelcast TCP port `5701`.
Allow node-to-node traffic on the Hazelcast port, worker HTTP ports, and ActiveMQ `61616`.
Allow Consul `8500` only from trusted cluster hosts. ActiveMQ's web console on `8161` is
published for lab administration; firewall it from untrusted networks.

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
Design B enables one synchronous index backup by default. The optional CP subsystem stays
disabled (`HZ_CP_MEMBER_COUNT=0`); if enabled, configure at least three CP members.

Use `docker compose ... down` on each host to stop its profile. Keep the node 1 Consul and
ActiveMQ services available while other workers are expected to register and process events.
These Consul `-dev` profiles and published management ports are intended for a trusted lab
network, not an Internet-facing production deployment.
