// Package paxos implements single-decree Paxos over a fixed set of peers.
//
// The library manages a sequence of independent Paxos instances, one per
// slot number (seq). Applications call Start to propose a value for a slot
// and poll Status to learn what was decided; the intended use is a
// replicated log, where every replica applies decided values in slot order.
// Each peer is both a proposer and an acceptor. Peers talk over TCP.
//
// Instances below Min() are garbage-collected: once every peer has called
// Done(seq), state for slots <= seq is freed and can no longer be queried.
package paxos

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
)

// Proposal numbers are bit-packed: [round (upper bits) | peer ID (low bits)].
// Embedding the peer ID makes every peer's proposal numbers globally unique
// without cross-peer coordination, at the cost of capping the cluster at
// 2^peerIDBits peers.
const peerIDBits = 8

// acceptorState is one instance's acceptor bookkeeping.
type acceptorState struct {
	promised int // Np: highest proposal number seen in a Prepare
	accepted int // Na: highest proposal number accepted, -1 if none
	value    any // Va: value accepted with Na
}

// Paxos is one peer: proposer and acceptor for every instance, plus the
// bookkeeping needed to garbage-collect decided instances.
//
// Values proposed through Start cross the wire as gob-encoded interface
// values: applications proposing their own struct types must register them
// with gob.Register.
type Paxos struct {
	peers []string
	me    int // index into peers
	srv   *rpc.Server
	dead  atomic.Bool

	mu        sync.Mutex // guards everything below
	acceptors map[int]*acceptorState
	decisions map[int]any // seq -> decided value
	maxSeq    int         // highest seq seen in any Start or Decide
	done      []int       // done[i] = highest seq peer i has passed to Done
	freed     int         // instances below this have been garbage-collected
}

// New starts a peer listening on peers[me] and returns it. The peers slice
// must be identical (same order) on every peer.
func New(peers []string, me int) (*Paxos, error) {
	px := &Paxos{
		peers:     peers,
		me:        me,
		acceptors: make(map[int]*acceptorState),
		decisions: make(map[int]any),
		maxSeq:    -1,
		done:      make([]int, len(peers)),
		freed:     -1,
	}
	for i := range px.done {
		px.done[i] = -1
	}
	srv, err := rpc.Listen(peers[me], px.dispatch)
	if err != nil {
		return nil, err
	}
	px.srv = srv
	return px, nil
}

// Start begins agreement on instance seq with proposed value v and returns
// immediately; the protocol runs in a background goroutine. Paxos may decide
// some other proposer's value for the slot — callers learn the outcome from
// Status. Starting a seq below Min() is a no-op.
func (px *Paxos) Start(seq int, v any) {
	if seq < px.Min() {
		return
	}
	px.mu.Lock()
	if seq > px.maxSeq {
		px.maxSeq = seq
	}
	_, decided := px.decisions[seq]
	px.mu.Unlock()
	if decided {
		return
	}
	go px.propose(seq, v)
}

// Status reports whether instance seq has been decided and, if so, the
// decided value. It never contacts other peers. Instances below Min()
// report undecided: their state has been freed.
func (px *Paxos) Status(seq int) (decided bool, v any) {
	px.mu.Lock()
	defer px.mu.Unlock()
	v, decided = px.decisions[seq]
	return decided, v
}

// Done tells this peer that the application is finished with all instances
// <= seq. Once every peer has said so, the instances are freed. Each peer's
// done value spreads to the others by piggybacking on Prepare RPCs.
func (px *Paxos) Done(seq int) {
	px.mu.Lock()
	defer px.mu.Unlock()
	if seq > px.done[px.me] {
		px.done[px.me] = seq
	}
}

// Max returns the highest instance number this peer has seen.
func (px *Paxos) Max() int {
	px.mu.Lock()
	defer px.mu.Unlock()
	return px.maxSeq
}

// Min returns one more than the lowest Done value across all peers, as far
// as this peer knows. Instances below Min are forgotten. A peer that never
// calls Done holds the whole cluster's Min at 0 — by design, since freeing
// an instance it might still ask about would break agreement.
func (px *Paxos) Min() int {
	px.mu.Lock()
	m := px.minLocked()
	px.mu.Unlock()
	px.collectGarbage()
	return m
}

// Kill shuts the peer down: the listener closes and in-flight proposer
// goroutines exit at their next loop check.
func (px *Paxos) Kill() {
	px.dead.Store(true)
	px.srv.Close()
}

// Dead reports whether Kill has been called.
func (px *Paxos) Dead() bool { return px.dead.Load() }

// SetUnreliable toggles random request drops and reply losses on this
// peer's listener. Test hook.
func (px *Paxos) SetUnreliable(v bool) { px.srv.SetUnreliable(v) }

// SetDeaf makes this peer ignore all incoming RPCs while still being able
// to send its own. Test hook.
func (px *Paxos) SetDeaf(v bool) { px.srv.SetDeaf(v) }

// RPCCount reports how many RPCs this peer has received. Test hook for
// bounding protocol cost.
func (px *Paxos) RPCCount() int { return px.srv.Requests() }

// minLocked computes Min. Caller holds mu.
func (px *Paxos) minLocked() int {
	doneByAll := math.MaxInt
	for _, d := range px.done {
		if d < doneByAll {
			doneByAll = d
		}
	}
	return doneByAll + 1
}

// collectGarbage frees instance state below Min. Called from the proposer
// loop, from Prepare (where done values arrive), and from Min itself.
func (px *Paxos) collectGarbage() {
	px.mu.Lock()
	defer px.mu.Unlock()
	m := px.minLocked()
	if m <= px.freed {
		return
	}
	for seq := range px.decisions {
		if seq < m {
			delete(px.decisions, seq)
		}
	}
	for seq := range px.acceptors {
		if seq < m {
			delete(px.acceptors, seq)
		}
	}
	px.freed = m
}
