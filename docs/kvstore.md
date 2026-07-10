# kvstore

A replicated key-value store on top of the [`paxos`](../paxos/) package.
Each `kvstore.Server` owns a Paxos peer; the consensus log defines the order
in which operations apply.

For protocol-level decisions, see [protocol.md](protocol.md).

## Layout

```
Clerk ──TCP──▶ Server ──┐
                        ├──▶ Paxos peer ──┐
Clerk ──TCP──▶ Server ──┤                 │
                        │                 ├── consensus log
Clerk ──TCP──▶ Server ──┤                 │
                        └──▶ Paxos peer ──┘
```

Each Server and its Paxos peer share a process but listen on separate
ports: clients hit the kv address, Paxos peers hit the paxos address. The
two address lists are passed independently to `NewServer`.

## Guarantees

- **Linearizability** — clients see a total order of operations consistent
  with real time. Paxos provides the order; the dedup table handles client
  retries.
- **At-most-once Put** — even if a reply is lost and the client retries,
  the put applies once.

## Non-obvious decisions

### Client retries reuse the same request ID

See `Get`/`put` in [clerk.go](../kvstore/clerk.go).

The server's dedup table is keyed on `RequestID`. Reusing the ID across
retries means a put that applied but lost its reply returns the same value
on retry instead of applying twice. Fresh IDs per retry would let a single
client call apply twice.

### The server holds its lock through the entire Paxos round

See `Get`/`Put` in [server.go](../kvstore/server.go).

Concurrent client RPCs to one replica are serialized end-to-end: lock, run
agreement, apply, unlock. Releasing the lock during agreement would allow
parallel requests, but ordering the applies and the `appliedSeq` updates
across them is subtle. The simple approach is correct; revisit if
per-replica throughput becomes the bottleneck.

### Winning a slot vs. filling a slot

See `agreeAndApply` in [server.go](../kvstore/server.go).

Proposing at slot `seq` doesn't mean winning it — Paxos may decide some
other replica's op there. The server keeps proposing at increasing slots
until one decides *its* op (detected by plain `==` on the `Op` struct, which
is why `Op` carries the request ID). Every slot between the last applied and
the winning one is then replayed in order before the server's own op
applies, so state never skips log entries.

### Get goes through the log too

A Get could be answered from local state, but that state may be stale — the
replica might not have applied ops that a majority already decided. Putting
the Get itself through Paxos forces the replica to catch up past every
earlier op before answering, which is what makes reads linearizable.
