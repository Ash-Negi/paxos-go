# Paxos protocol notes

Non-obvious decisions and invariants in the [`paxos`](../paxos/) package.
Inline comments cover line-level choices; this file covers anything that
spans the protocol.

## Invariants

The implementation must preserve two safety properties for every instance
(every `seq`):

1. **Agreement** — at most one value is ever decided.
2. **Validity** — a decided value must have been proposed by some peer.

Liveness (something *eventually* gets decided) is best-effort and depends on
fewer than half the peers being faulty and the network eventually delivering
messages.

## Non-obvious decisions

### Acceptor accepts on `n >= promised`, not `n > promised`

See `accept` in [acceptor.go](../paxos/acceptor.go).

When a proposer wins phase 1 with proposal number `n`, the acceptor has
already recorded `promised = n`. In phase 2 the same proposer sends Accept
with the same `n`. Requiring strictly greater would reject the proposer's
own Accept. Lamport's spec uses `>=` here for exactly this reason.

### Proposal number encoding: `(round << 8) | peerID`

See `proposalAfter` in [proposer.go](../paxos/proposer.go).

Proposal numbers must be (a) globally unique across peers and (b)
monotonically increasing per proposer. Packing a per-peer round counter in
the high bits and the peer ID in the low 8 bits gives both: ties on the
round are broken by peer ID, and incrementing the round always produces a
strictly higher number.

This caps the cluster at 256 peers. Fine for now; revisit if it grows.

### Retries outbid via the local acceptor's `promised`

A losing proposer never hears its competitor's number directly. But the
competitor's Prepare raised *our own* acceptor's `promised`, so each retry
reads that and generates the next round above it — retries climb past every
proposal this peer has ever seen.

### Randomized backoff between attempts

See the constants at the top of [proposer.go](../paxos/proposer.go).

Two racing proposers can livelock: each one's Prepare invalidates the
other's promises, and neither ever reaches a majority in phase 2.
Randomized, capped exponential backoff between retries breaks the symmetry.
The 50ms cap is tuned for in-process tests; a deployment with real network
latencies should raise it.

### Garbage collection via `Done`/`Min`

See `collectGarbage` in [paxos.go](../paxos/paxos.go).

A peer cannot forget instance `seq` until *every* peer has called
`Done(seq)` or higher — otherwise a lagging peer could ask about the
instance and get no answer where an answer once existed. `Min()` is
`1 + min(done[i])`, so anything below `Min` is safe to drop. Done values
spread by piggybacking on Prepare RPCs (both directions), costing zero
extra messages.

### Decide is fire-and-forget

See `broadcastDecide` in [proposer.go](../paxos/proposer.go).

Once a value has been accepted by a majority under proposal `n`, no other
value can ever win the instance: any later proposer's phase 1 majority must
intersect the accepting majority, so it adopts the accepted value rather
than its own. Decide is therefore just an announcement — missing it delays
learning the value but can never change it.

## The failure model in tests

The transport ([internal/rpc](../internal/rpc/rpc.go)) can drop ~10% of
requests before processing and discard the reply of ~20% after processing.
The second case matters most: the RPC executed but the caller sees a
failure, so every handler must tolerate re-execution. Paxos handlers are
naturally idempotent; the kvstore layer needs a dedup table
(see [kvstore.md](kvstore.md)).
