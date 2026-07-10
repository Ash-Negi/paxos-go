# Sharding

`shardmaster` and `shardkv` split the keyspace across multiple independent
`kvstore`-style replica groups, each running its own Paxos log. For the
base consensus and single-group store, see [protocol.md](protocol.md) and
[kvstore.md](kvstore.md) — this document only covers what sharding adds.

## Layout

```
              ┌── shardmaster (own Paxos log, tracks Config history) ──┐
              │                                                        │
Clerk ──┐     ▼                                                        │
        ├──▶ group 0 (own Paxos log) ──┐                               │
Clerk ──┤                              ├── shard handoff (LoadShards) ─┘
        └──▶ group 1 (own Paxos log) ──┘
```

`shardmaster` is itself a small Paxos-replicated service: every
Join/Leave/Move/Query goes through its own log so all master replicas apply
the same sequence of configuration changes, the same pattern `kvstore` uses
for key/value state (see `shardmaster.Master.execute`).

Each `shardkv.Server` runs a background loop (`runTick`) that polls
`shardmaster` for the next configuration. When one exists, the replica
proposes a `Config` op through its own group's Paxos log — so every replica
in the group applies the same reconfiguration at the same log position —
then ships any shards it's giving up to their new owner via `LoadShards`,
retried until acknowledged.

## Non-obvious decisions

### Get goes through the shard-ownership check twice

A client's key can belong to a shard this replica doesn't own — either
never did, or is mid-handoff. `shardAccessible` checks this before an op
even enters the Paxos log (cheap early rejection); `apply*` checks it again
after the op is decided, because ownership can change while the op is in
flight (a `Config` op for a later slot can decide before this client's op
does). Both checks are `owned[shard] && !stale[shard]` — see
`Server.shardAccessible` and the `apply*` methods in
[server.go](../shardkv/server.go).

### No `KeySent`-style sentinel string

The MIT 6.824 reference (and this project's earlier Java port) signal
"this replica doesn't own the shard" by having the op-apply functions
return a magic string (`"KeySent"`) instead of the real value, and having
the caller compare the result against that constant. That's a live bug:
`Put("k", "KeySent")` followed by `Get("k")` returns the literal stored
value `"KeySent"`, which the caller then misreads as the sentinel and
wrongly reports `ErrWrongGroup` instead of the correct value. `apply` and
its callers here return `(value string, wrongGroup bool)` instead — the
signal is a distinct type, not a value that could collide with real user
data.

### `Op.OpID` is the only field ever compared

Op carries slices and maps (`ShardData`, `ShardsToSend`), so it isn't
comparable with `==`. That's fine: `applyOperation` only needs to tell
"was the value decided at this slot our request or someone else's", and
`OpID` (a 62-bit random client-generated ID) already answers that
uniquely — no need for full structural equality.

### Reconfiguration is itself a Paxos op, not a side effect

`tick()` doesn't mutate `owned`/`stale` directly — it computes the new
ownership and proposes a `Config` op carrying that computation, then
applies whatever the log decides (which might be a different replica's
`Config` proposal for the same transition, or a client op that raced
ahead of it). This guarantees every replica in the group changes ownership
at the same point in its log, not "whenever its own tick loop happens to
run" — otherwise two replicas could disagree about who owns a shard during
the transition window.

### The receiving side merges the sender's dedup cache

`LoadShards` carries the sending replica's `applied` map (via
`CachedResults`) for the shards being transferred, and the receiver merges
it into its own `applied` map (see `applyReceive`). Without this, a client
retry that already succeeded against the old owner (whose reply was lost)
would replay against the new owner and could apply a `PutHash` a second
time.
