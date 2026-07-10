# paxos-go

A Go implementation of Lamport's Paxos consensus algorithm and a replicated
key-value store built on top of it. A rewrite of my earlier
[paxos-java](https://github.com/Ash-Negi/paxos-java) with a cleaner package
layout; both descend from the MIT 6.824 lab design.

Zero dependencies outside the standard library.

## Layout

| Package | Purpose |
| --- | --- |
| [`paxos/`](paxos/) | The consensus protocol. Each peer is both proposer and acceptor; peers talk over TCP. Manages a sequence of instances (a log), garbage-collected via `Done`/`Min`. |
| [`kvstore/`](kvstore/) | Replicated key-value store layered on `paxos`. Linearizable Get/Put, at-most-once Put across client retries. |
| [`shardmaster/`](shardmaster/) | Assigns shards of the keyspace to replica groups; itself a small Paxos-replicated service so all master replicas agree on the config history. |
| [`shardkv/`](shardkv/) | Key-value store sharded across multiple independent `kvstore`-style replica groups, each with its own Paxos log. Reconfiguration and shard handoff run through the same log. |
| [`internal/rpc/`](internal/rpc/) | Minimal gob-over-TCP transport shared by all four service packages, with the fault-injection knobs (dropped requests, lost replies, deaf peers) the tests rely on. |
| [`internal/hashchain/`](internal/hashchain/) | The FNV-1a value-chaining scheme behind PutHash, shared by `kvstore` and `shardkv`. |
| [`cmd/paxos-server/`](cmd/paxos-server/) | HTTP demo — a Paxos cluster behind `/propose`, `/status`, `/done`, `/min`, `/max`, `/cluster`. Runs all peers in one process locally, or one peer per process for Kubernetes. |
| [`docs/`](docs/) | Protocol invariants and the non-obvious design decisions. |
| [`k8s/`](k8s/) | StatefulSet deployment: one pod per peer, headless service for peer discovery, minikube-ready. |

## Status

- [x] Basic Paxos: Prepare, Accept, Decide phases
- [x] Log compaction via `Done`/`Min` (peers gossip their done sequence)
- [x] Failure tests: unreliable network, deaf peers, late-joining peers, RPC-count bounds
- [x] Replicated key-value store with linearizable Get/Put and at-most-once Put
- [x] Sharded KV store across multiple Paxos groups, with live reconfiguration and shard handoff
- [x] Kubernetes deployment (StatefulSet, one pod per peer)
- [ ] Write-ahead log for crash-and-restart safety
- [ ] Log catch-up and snapshot transfer for rejoining nodes
- [ ] Prometheus metrics

## Tests

```
go test -race -short ./...
```

- `paxos` — happy-path agreement plus adversarial conditions: unreliable
  networks, deaf peers, late-joining peers, contention at cluster sizes up
  to 13, and RPC-count bounds.
- `kvstore` — basic put/get, concurrent clients, and PutHash chains under an
  unreliable network (the strongest at-most-once probe in the suite).
- `shardmaster` — join/leave/move, historical config queries, concurrent
  reconfiguration, and minimal-transfer checks (joining/leaving a group
  never moves a shard that didn't need to move).
- `shardkv` — reconfiguration while serving live traffic, killed replicas
  and killed groups, and concurrent PutHash chains racing live shard moves
  under an unreliable network.

Dropping `-short` adds two scalability characterization runs that measure
throughput and RPCs per agreement at cluster sizes 3–13, with and without
proposer contention; run with `-v` to see the tables.

## Run the demo

```
go run ./cmd/paxos-server
```

Then drive the cluster from another shell:

```
curl -X POST localhost:8080/propose -d '{"seq":0,"value":"hello","peer":0}'
curl 'localhost:8080/status?seq=0&peer=1'
```

## Run on Kubernetes (minikube)

Brings up a 3-peer cluster as a StatefulSet, one peer per pod. Pods discover
each other via the headless `paxos` Service; clients hit any peer through the
load-balanced `paxos-client` Service. Each pod derives its peer index from
its hostname ordinal (`paxos-1` → peer 1). There is no persistent storage
yet — pod restarts wipe Paxos state (see roadmap).

```
# Build the image inside minikube's Docker daemon so the cluster can pull it.
minikube start
eval $(minikube docker-env)
docker build -t paxos-server:latest .

# Deploy and watch the pods come up.
kubectl apply -f k8s/
kubectl get pods -l app=paxos -w

# Drive the cluster.
minikube service paxos-client --url
# -> http://127.0.0.1:<port>
curl -X POST http://127.0.0.1:<port>/propose -d '{"seq":0,"value":"hello"}'
curl "http://127.0.0.1:<port>/status?seq=0"
```

In Kubernetes mode each pod serves only its own peer — the `peer` field in
requests is optional and ignored. To inspect a specific peer, port-forward:
`kubectl port-forward paxos-1 8080:8080`.

To scale, change `replicas` in [k8s/statefulset.yaml](k8s/statefulset.yaml)
and the `PEERS` list in [k8s/configmap.yaml](k8s/configmap.yaml) to match,
then re-apply.

## Design notes

- [docs/protocol.md](docs/protocol.md) — protocol invariants and decisions:
  proposal-number encoding, `>=` vs `>` in the acceptor, randomized backoff,
  garbage collection.
- [docs/kvstore.md](docs/kvstore.md) — the store layer: request dedup,
  serialized agreement, catch-up, idempotency.
- [docs/sharding.md](docs/sharding.md) — shardmaster/shardkv: reconfiguration
  as a Paxos op, shard handoff, and the dedup-cache merge on transfer.

## Requirements

Go 1.23+. Nothing else.
