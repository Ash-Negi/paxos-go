package paxos

// The acceptor side of the protocol: the three RPC handlers and the wire
// types they exchange. Handlers are invoked both remotely (via dispatch)
// and directly by this peer's own proposer, which skips the network.

import "fmt"

// Method names on the wire.
const (
	methodPrepare = "Paxos.Prepare"
	methodAccept  = "Paxos.Accept"
	methodDecide  = "Paxos.Decide"
)

// PrepareArgs is a phase-1 request: "promise to reject proposals below N".
// It carries the sender's Done value so garbage-collection info spreads
// with normal protocol traffic instead of needing its own RPC.
type PrepareArgs struct {
	Seq    int
	N      int
	Sender int // proposer's peer index, keys the Done piggyback
	Done   int // proposer's own Done value
}

// PrepareReply reports whether the promise was granted and, if this
// acceptor has already accepted a value for the instance, which one.
type PrepareReply struct {
	OK   bool
	Na   int // highest proposal number accepted, -1 if none
	Va   any // value accepted with Na
	Done int // acceptor's own Done value, gossiped back
}

// AcceptArgs is a phase-2 request: "accept value V under proposal N".
type AcceptArgs struct {
	Seq int
	N   int
	V   any
}

// AcceptReply reports whether the acceptor took the value.
type AcceptReply struct {
	OK bool
}

// DecideArgs announces the chosen value for an instance.
type DecideArgs struct {
	Seq int
	V   any
}

// DecideReply is empty; Decide cannot be refused.
type DecideReply struct{}

// prepare handles phase 1. The acceptor promises not to honor proposals
// numbered below N by recording N as promised; if it has already accepted
// a value it reports that too, which is what forces a later proposer to
// adopt rather than overwrite it.
func (px *Paxos) prepare(args *PrepareArgs, reply *PrepareReply) {
	px.mu.Lock()
	acc := px.acceptorFor(args.Seq)
	if args.N > acc.promised {
		acc.promised = args.N
		reply.OK = true
		reply.Na = acc.accepted
		reply.Va = acc.value
	}
	reply.Done = px.done[px.me]
	if args.Done > px.done[args.Sender] {
		px.done[args.Sender] = args.Done
	}
	px.mu.Unlock()
	px.collectGarbage()
}

// accept handles phase 2. The comparison is >=, not >: the proposer that
// just won phase 1 with N has this acceptor's promised == N, and its own
// Accept must not be turned away.
func (px *Paxos) accept(args *AcceptArgs, reply *AcceptReply) {
	px.mu.Lock()
	defer px.mu.Unlock()
	acc := px.acceptorFor(args.Seq)
	if args.N >= acc.promised {
		acc.promised = args.N
		acc.accepted = args.N
		acc.value = args.V
		reply.OK = true
	}
}

// decide records the chosen value. Decisions are final, so no checks.
func (px *Paxos) decide(args *DecideArgs, _ *DecideReply) {
	px.mu.Lock()
	defer px.mu.Unlock()
	px.decisions[args.Seq] = args.V
	if args.Seq > px.maxSeq {
		px.maxSeq = args.Seq
	}
}

// acceptorFor returns instance seq's acceptor state, creating it on first
// touch. Caller holds mu.
func (px *Paxos) acceptorFor(seq int) *acceptorState {
	acc := px.acceptors[seq]
	if acc == nil {
		acc = &acceptorState{promised: -1, accepted: -1}
		px.acceptors[seq] = acc
	}
	return acc
}

// dispatch routes an incoming RPC to its handler.
func (px *Paxos) dispatch(method string, decode func(any) error) (any, error) {
	switch method {
	case methodPrepare:
		var args PrepareArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply PrepareReply
		px.prepare(&args, &reply)
		return &reply, nil
	case methodAccept:
		var args AcceptArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply AcceptReply
		px.accept(&args, &reply)
		return &reply, nil
	case methodDecide:
		var args DecideArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply DecideReply
		px.decide(&args, &reply)
		return &reply, nil
	default:
		return nil, fmt.Errorf("paxos: unknown method %q", method)
	}
}
