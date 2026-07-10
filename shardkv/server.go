package shardkv

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/hashchain"
	"github.com/Ash-Negi/paxos-go/internal/rpc"
	"github.com/Ash-Negi/paxos-go/paxos"
	"github.com/Ash-Negi/paxos-go/shardmaster"
)

// Server is one replica in a shardkv replica group. Each group runs its
// own independent Paxos log; shardmaster decides which group owns which
// shard, and a background loop (see reconfig.go) keeps this replica's
// ownership in sync with the latest configuration, shipping shard data to
// the new owner on handoff.
//
// Like kvstore.Server, a Server holds its lock through an entire Paxos
// round: Get, Put, and LoadShards all serialize end-to-end through mu.
type Server struct {
	gid  int64
	me   int
	sm   *shardmaster.Clerk
	px   *paxos.Paxos
	srv  *rpc.Server
	dead atomic.Bool

	mu              sync.Mutex
	kvstore         [shardmaster.NShards]map[string]string
	groups          map[int64][]string // gid -> servers, latest known
	applied         map[int64]string   // opID -> result, for dedup
	owned           [shardmaster.NShards]bool
	stale           [shardmaster.NShards]bool // mid-transfer, out or in
	lastAppliedSeq  int
	num             int // config this replica is currently serving, -1 initially
	processedConfig int // highest config num the tick loop has driven through Paxos
}

// NewServer starts replica me of replica group gid. shardmasters are the
// shardmaster cluster's client addresses; kvAddrs the client-facing
// addresses of all replicas in this group; paxosAddrs the peer addresses
// of the Paxos cluster backing this group. All three are indexed by me
// where applicable.
func NewServer(gid int64, shardmasters, kvAddrs, paxosAddrs []string, me int) (*Server, error) {
	px, err := paxos.New(paxosAddrs, me)
	if err != nil {
		return nil, err
	}
	s := &Server{
		gid:     gid,
		me:      me,
		sm:      shardmaster.NewClerk(shardmasters),
		px:      px,
		groups:  make(map[int64][]string),
		applied: make(map[int64]string),
		num:     -1,
	}
	for i := range s.kvstore {
		s.kvstore[i] = make(map[string]string)
		s.stale[i] = true
	}
	srv, err := rpc.Listen(kvAddrs[me], s.dispatch)
	if err != nil {
		px.Kill()
		return nil, err
	}
	s.srv = srv
	go s.runTick()
	return s, nil
}

// Get handles a client read.
func (s *Server) Get(args *GetArgs, reply *GetReply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.shardAccessible(key2shard(args.Key)) {
		reply.Err = ErrWrongGroup
		return
	}
	value, wrongGroup := s.applyOperation(clientOp(args.RequestID, "Get", args.Key, ""))
	if wrongGroup {
		reply.Err = ErrWrongGroup
		return
	}
	reply.Err = OK
	reply.Value = value
}

// Put handles a client write.
func (s *Server) Put(args *PutArgs, reply *PutReply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.shardAccessible(key2shard(args.Key)) {
		reply.Err = ErrWrongGroup
		return
	}
	kind := "Put"
	if args.DoHash {
		kind = "PutHash"
	}
	value, wrongGroup := s.applyOperation(clientOp(args.RequestID, kind, args.Key, args.Value))
	if wrongGroup {
		reply.Err = ErrWrongGroup
		return
	}
	reply.Err = OK
	reply.PreviousValue = value
}

// LoadShards receives a shard handoff from a group giving up ownership.
func (s *Server) LoadShards(args *SendArgs, reply *SendReply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.num > args.Num {
		// Already past this config; the sender can stop retrying.
		reply.Err = OK
		return
	}
	o := receiveOp(args.RequestID, args.Num, args.ShardData, args.ShardsBeingCopied, args.CachedResults)
	if _, wrongGroup := s.applyOperation(o); wrongGroup {
		reply.Err = ErrWrongGroup
	} else {
		reply.Err = OK
	}
}

// shardAccessible reports whether this replica can currently serve shard.
// Caller holds mu.
func (s *Server) shardAccessible(shard int) bool {
	return s.owned[shard] && !s.stale[shard]
}

// applyOperation gets details into the Paxos log and applies whatever the
// log actually decides at each slot in turn — catching up on other
// replicas' or other clients' ops along the way — until the slot that
// decides is details itself. Caller holds mu.
//
// wrongGroup reports that details' key belongs to a shard this replica
// doesn't (yet, or any longer) own; callers must not cache such a result,
// since it says nothing about the operation itself.
func (s *Server) applyOperation(details op) (value string, wrongGroup bool) {
	if cached, ok := s.applied[details.OpID]; ok {
		return cached, false
	}

	backoff := 10 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for !s.dead.Load() {
		seq := s.lastAppliedSeq
		decided, v := s.px.Status(seq)
		if !decided {
			s.px.Start(seq, details)
			time.Sleep(backoff)
			if backoff < maxBackoff {
				backoff *= 2
			}
			continue
		}
		if backoff > time.Second {
			backoff = time.Second
		}
		o := v.(op)
		value, wrongGroup = s.apply(o, details)
		if !wrongGroup {
			s.applied[o.OpID] = value
		}
		if details.OpID == o.OpID {
			break
		}
		s.lastAppliedSeq++
	}
	s.lastAppliedSeq++
	return value, wrongGroup
}

// apply runs one decided op against local state. details is the op this
// replica is actually trying to serve — only applyReceive needs it, to
// tell whether the key details wants is now servable. Caller holds mu.
func (s *Server) apply(decided, details op) (value string, wrongGroup bool) {
	switch decided.Kind {
	case "Receive":
		return s.applyReceive(decided, details)
	case "Config":
		s.applyConfig(decided)
		return "", false
	case "Put":
		return s.applyPut(decided)
	case "PutHash":
		return s.applyPutHash(decided)
	case "Get":
		return s.applyGet(decided)
	default:
		return "", false
	}
}

func (s *Server) applyReceive(decided, details op) (value string, wrongGroup bool) {
	for id, v := range decided.CachedResults {
		s.applied[id] = v
	}
	for _, shard := range decided.ShardsBeingCopied {
		incoming := decided.ShardData[shard]
		clone := make(map[string]string, len(incoming))
		for k, v := range incoming {
			clone[k] = v
		}
		s.kvstore[shard] = clone
		s.stale[shard] = false
	}
	if details.Kind == "Get" || details.Kind == "Put" || details.Kind == "PutHash" {
		if s.stale[key2shard(details.Key)] {
			return "", true
		}
	}
	return "", false
}

func (s *Server) applyConfig(decided op) {
	if s.num >= decided.Num {
		return
	}
	s.dispatchShards(decided.ShardsToSend, decided.Num, decided.OpID)
	s.owned = decided.ShardOwnership
	s.num = decided.Num
	for i := range s.stale {
		s.stale[i] = s.stale[i] || decided.StaleShards[i]
	}
}

func (s *Server) applyPut(decided op) (value string, wrongGroup bool) {
	shard := key2shard(decided.Key)
	if !s.owned[shard] && s.stale[shard] {
		return "", true
	}
	s.kvstore[shard][decided.Key] = decided.Value
	return "", false
}

func (s *Server) applyPutHash(decided op) (value string, wrongGroup bool) {
	shard := key2shard(decided.Key)
	if !s.owned[shard] && s.stale[shard] {
		return "", true
	}
	prev := s.kvstore[shard][decided.Key]
	s.kvstore[shard][decided.Key] = hashchain.Next(prev, decided.Value)
	return prev, false
}

func (s *Server) applyGet(decided op) (value string, wrongGroup bool) {
	shard := key2shard(decided.Key)
	if !s.owned[shard] && s.stale[shard] {
		return "", true
	}
	return s.kvstore[shard][decided.Key], false
}

// Kill shuts the replica down along with its Paxos peer.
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
	case methodLoadShards:
		var args SendArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply SendReply
		s.LoadShards(&args, &reply)
		return &reply, nil
	default:
		return nil, fmt.Errorf("shardkv: unknown method %q", method)
	}
}
