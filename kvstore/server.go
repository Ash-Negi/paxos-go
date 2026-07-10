package kvstore

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
	"github.com/Ash-Negi/paxos-go/paxos"
)

// Server is one replica of the key/value store. It owns a Paxos peer and a
// separate client-facing listener; the two address lists are independent
// but share the same index for a given replica.
//
// Concurrency model: Get and Put hold mu through the whole Paxos agreement
// and apply. Concurrent client requests to one replica are therefore
// serialized — simple and correct. Revisit if per-replica throughput ever
// becomes the bottleneck.
type Server struct {
	me   int
	px   *paxos.Paxos
	srv  *rpc.Server
	dead atomic.Bool

	mu         sync.Mutex        // guards everything below
	appliedSeq int               // highest Paxos seq applied to data
	data       map[string]string //
	applied    map[int64]string  // requestID -> value returned at first apply
}

// NewServer starts replica me. kvAddrs are the client-facing addresses of
// all replicas, paxosAddrs the peer addresses of the underlying Paxos
// cluster; both are indexed by me.
func NewServer(kvAddrs, paxosAddrs []string, me int) (*Server, error) {
	px, err := paxos.New(paxosAddrs, me)
	if err != nil {
		return nil, err
	}
	s := &Server{
		me:      me,
		px:      px,
		data:    make(map[string]string),
		applied: make(map[int64]string),
	}
	srv, err := rpc.Listen(kvAddrs[me], s.dispatch)
	if err != nil {
		px.Kill()
		return nil, err
	}
	s.srv = srv
	return s, nil
}

// Get handles a client read.
func (s *Server) Get(args *GetArgs, reply *GetReply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := Op{Kind: "Get", Key: args.Key, RequestID: args.RequestID}
	reply.Err, reply.Value = s.agreeAndApply(op)
}

// Put handles a client write.
func (s *Server) Put(args *PutArgs, reply *PutReply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := Op{Kind: "Put", Key: args.Key, Value: args.Value, RequestID: args.RequestID, DoHash: args.DoHash}
	reply.Err, reply.PreviousValue = s.agreeAndApply(op)
}

// agreeAndApply gets op into the Paxos log and applies it. It proposes at
// increasing slots until Paxos decides our op for one of them (a slot can
// go to a different server's op — then we move to the next), replays any
// intervening slots decided by others, and finally applies op itself.
// Caller holds mu.
func (s *Server) agreeAndApply(op Op) (err, value string) {
	seq := s.appliedSeq + 1
	for {
		s.px.Start(seq, op)
		v, ok := s.waitDecided(seq)
		if !ok {
			return "", "" // killed
		}
		if decided, isOp := v.(Op); isOp && decided == op {
			break
		}
		seq++
	}

	// Catch up: slots between our last applied and the one we won were
	// filled by other replicas' ops while we retried.
	for idx := s.appliedSeq + 1; idx < seq; idx++ {
		v, ok := s.waitDecided(idx)
		if !ok {
			return "", ""
		}
		if o, isOp := v.(Op); isOp {
			s.apply(o)
		}
	}

	err, value = s.apply(op)
	s.appliedSeq = seq
	s.px.Done(seq)
	return err, value
}

// waitDecided polls Paxos until slot seq is decided. False once killed.
func (s *Server) waitDecided(seq int) (any, bool) {
	for !s.dead.Load() {
		if decided, v := s.px.Status(seq); decided {
			return v, true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, false
}

// apply runs op against local state and returns what the client should be
// told. Caller holds mu.
func (s *Server) apply(op Op) (err, value string) {
	switch op.Kind {
	case "Put":
		// At-most-once: a retried Put (same RequestID) returns whatever
		// the first application returned, and does not re-apply.
		if prev, seen := s.applied[op.RequestID]; seen {
			return OK, prev
		}
		old := s.data[op.Key]
		if op.DoHash {
			s.data[op.Key] = hashChain(old, op.Value)
		} else {
			s.data[op.Key] = op.Value
			old = "" // only PutHash callers need the old value; save memory
		}
		s.applied[op.RequestID] = old
		return OK, old
	case "Get":
		if v, ok := s.data[op.Key]; ok {
			return OK, v
		}
		return ErrNoKey, ""
	}
	return "", ""
}

// Kill shuts down the replica and its Paxos peer.
func (s *Server) Kill() {
	s.dead.Store(true)
	s.srv.Close()
	s.px.Kill()
}

// SetUnreliable toggles fault injection on both the client-facing listener
// and the underlying Paxos peer. Test hook.
func (s *Server) SetUnreliable(v bool) {
	s.srv.SetUnreliable(v)
	s.px.SetUnreliable(v)
}

// dispatch routes an incoming client RPC to its handler.
func (s *Server) dispatch(method string, decode func(any) error) (any, error) {
	switch method {
	case methodGet:
		var args GetArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply GetReply
		s.Get(&args, &reply)
		return &reply, nil
	case methodPut:
		var args PutArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply PutReply
		s.Put(&args, &reply)
		return &reply, nil
	default:
		return nil, errUnknownMethod(method)
	}
}

type errUnknownMethod string

func (e errUnknownMethod) Error() string { return "kvstore: unknown method " + string(e) }
