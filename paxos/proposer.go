package paxos

// The proposer side of the protocol: one goroutine per Start call, driving
// Prepare / Accept / Decide rounds until the instance is decided or the
// peer is killed.

import (
	"math/rand/v2"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
)

const (
	// Backoff between proposal attempts. When two proposers race, each
	// one's Prepare can invalidate the other's forever; randomized backoff
	// breaks the symmetry. The cap is tuned for in-process tests — raise
	// it for deployments with real network latency.
	initialBackoff = 10 * time.Millisecond
	maxBackoff     = 50 * time.Millisecond

	// How long the proposer waits for each additional reply before giving
	// up on the round. A safety net: unreachable peers already fail fast
	// via the RPC timeouts below.
	replyWait = 2 * time.Second

	dialTimeout = 500 * time.Millisecond
	callTimeout = 2 * time.Second
)

// propose drives instance seq to a decision, retrying with higher proposal
// numbers until some value — ours or an earlier proposer's — is chosen.
func (px *Paxos) propose(seq int, v any) {
	backoff := initialBackoff
	for first := true; !px.dead.Load(); first = false {
		px.collectGarbage()
		if !first {
			backoff = min(backoff*3/2, maxBackoff)
			time.Sleep(backoff + rand.N(backoff))
		}

		px.mu.Lock()
		if _, decided := px.decisions[seq]; decided {
			px.mu.Unlock()
			return
		}
		// Outbid the highest proposal this peer has promised so far. Other
		// proposers' rejections don't reach us directly, but their Prepares
		// raise our local acceptor's bar, so retries climb past them.
		promised := -1
		if acc := px.acceptors[seq]; acc != nil {
			promised = acc.promised
		}
		myDone := px.done[px.me]
		px.mu.Unlock()

		n := px.proposalAfter(promised)

		value, ok := px.runPrepare(seq, n, v, myDone)
		if !ok {
			continue
		}
		if !px.runAccept(seq, n, value) {
			continue
		}
		px.broadcastDecide(seq, value)
		px.collectGarbage()
		return
	}
}

// proposalAfter returns a proposal number strictly greater than prev that
// no other peer can ever generate: a per-peer round counter in the upper
// bits, this peer's index in the low peerIDBits.
func (px *Paxos) proposalAfter(prev int) int {
	round := prev>>peerIDBits + 1
	return round<<peerIDBits | px.me
}

// runPrepare runs phase 1 against all peers. On winning a majority it
// returns the value to take into phase 2: v, unless some acceptor in the
// majority had already accepted a value — then Paxos obliges us to adopt
// the one accepted under the highest proposal number.
func (px *Paxos) runPrepare(seq, n int, v any, myDone int) (any, bool) {
	args := &PrepareArgs{Seq: seq, N: n, Sender: px.me, Done: myDone}

	replies := make(chan *PrepareReply, len(px.peers))
	for i, addr := range px.peers {
		if i == px.me {
			var reply PrepareReply
			px.prepare(args, &reply)
			replies <- &reply
			continue
		}
		go func() {
			var reply PrepareReply
			if !rpc.Call(addr, methodPrepare, args, &reply, dialTimeout, callTimeout) {
				replies <- nil
				return
			}
			px.recordDone(i, reply.Done)
			replies <- &reply
		}()
	}

	granted, responded := 0, 0
	highestNa := -1
	value := v
	for responded < len(px.peers) && granted < px.majority() {
		select {
		case reply := <-replies:
			responded++
			if reply == nil || !reply.OK {
				continue
			}
			granted++
			if reply.Na > highestNa {
				highestNa = reply.Na
				value = reply.Va
			}
		case <-time.After(replyWait):
			return nil, false
		}
	}
	return value, granted >= px.majority()
}

// runAccept runs phase 2: ask every acceptor to take (n, value). True once
// a majority has.
func (px *Paxos) runAccept(seq, n int, value any) bool {
	args := &AcceptArgs{Seq: seq, N: n, V: value}

	oks := make(chan bool, len(px.peers))
	for i, addr := range px.peers {
		if i == px.me {
			var reply AcceptReply
			px.accept(args, &reply)
			oks <- reply.OK
			continue
		}
		go func() {
			var reply AcceptReply
			oks <- rpc.Call(addr, methodAccept, args, &reply, dialTimeout, callTimeout) && reply.OK
		}()
	}

	accepted, responded := 0, 0
	for responded < len(px.peers) && accepted < px.majority() {
		select {
		case ok := <-oks:
			responded++
			if ok {
				accepted++
			}
		case <-time.After(replyWait):
			return false
		}
	}
	return accepted >= px.majority()
}

// broadcastDecide announces the chosen value to every peer, fire-and-forget.
// A peer that misses it learns the value the next time any proposer touches
// the instance, or decides it again itself — deciding twice is harmless
// because only one value can ever win phase 2.
func (px *Paxos) broadcastDecide(seq int, value any) {
	args := &DecideArgs{Seq: seq, V: value}
	var reply DecideReply
	px.decide(args, &reply)
	for i, addr := range px.peers {
		if i == px.me {
			continue
		}
		go func() {
			var reply DecideReply
			rpc.Call(addr, methodDecide, args, &reply, dialTimeout, callTimeout)
		}()
	}
}

// recordDone merges a Done value gossiped by peer into our table.
func (px *Paxos) recordDone(peer, done int) {
	px.mu.Lock()
	defer px.mu.Unlock()
	if done > px.done[peer] {
		px.done[peer] = done
	}
}

func (px *Paxos) majority() int { return len(px.peers)/2 + 1 }
