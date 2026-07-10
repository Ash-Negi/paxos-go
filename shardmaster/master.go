package shardmaster

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
	"github.com/Ash-Negi/paxos-go/paxos"
)

// Master is one replica of the shardmaster. Every Join/Leave/Move/Query
// goes through Paxos agreement so all replicas apply the same sequence of
// configuration changes in the same order — the master's state is itself
// a small replicated log, the same pattern kvstore uses for key/value data.
type Master struct {
	me   int
	px   *paxos.Paxos
	srv  *rpc.Server
	dead atomic.Bool

	mu      sync.Mutex
	configs []Config // configs[0] is the initial empty configuration
	nextSeq int      // next Paxos slot this replica will consult
}

// NewMaster starts replica me. smAddrs are the client-facing addresses of
// all replicas; paxosAddrs the peer addresses of the Paxos cluster backing
// this shardmaster group.
func NewMaster(smAddrs, paxosAddrs []string, me int) (*Master, error) {
	px, err := paxos.New(paxosAddrs, me)
	if err != nil {
		return nil, err
	}
	m := &Master{
		me:      me,
		px:      px,
		configs: []Config{{Groups: map[int64][]string{}}},
	}
	srv, err := rpc.Listen(smAddrs[me], m.dispatch)
	if err != nil {
		px.Kill()
		return nil, err
	}
	m.srv = srv
	return m, nil
}

// Join registers gid as a replica group reachable at args.Servers and
// rebalances shards onto it.
func (m *Master) Join(args *JoinArgs, reply *JoinReply) {
	m.execute(op{OpID: nrand(), Kind: "Join", GID: args.GID, Servers: args.Servers})
}

// Leave removes gid and rebalances its shards onto the remaining groups.
func (m *Master) Leave(args *LeaveArgs, reply *LeaveReply) {
	m.execute(op{OpID: nrand(), Kind: "Leave", GID: args.GID})
}

// Move reassigns one shard to gid directly. Callers that want a specific
// placement — including tests — use this instead of Join/Leave.
func (m *Master) Move(args *MoveArgs, reply *MoveReply) {
	m.execute(op{OpID: nrand(), Kind: "Move", GID: args.GID, Shard: args.Shard})
}

// Query returns configuration args.Num, or the latest if Num is -1 or
// beyond the known history.
func (m *Master) Query(args *QueryArgs, reply *QueryReply) {
	m.execute(op{OpID: nrand(), Kind: "Query", Num: args.Num})

	m.mu.Lock()
	defer m.mu.Unlock()
	idx := args.Num
	if idx < 0 || idx >= len(m.configs) {
		idx = len(m.configs) - 1
	}
	reply.Config = m.configs[idx]
}

// execute drives o through the Paxos log: propose at increasing slots,
// applying whatever the log actually decided at each one — which may be
// some other replica's op, not o — until the slot that decides is o
// itself. Every Join/Leave/Move/Query for this replica serializes through
// this one method, mirroring kvstore's design.
func (m *Master) execute(o op) {
	backoff := 10 * time.Millisecond
	const maxBackoff = 10 * time.Second

	m.mu.Lock()
	defer m.mu.Unlock()
	for !m.dead.Load() {
		decided, ok := m.waitDecided(m.nextSeq, o, &backoff, maxBackoff)
		if !ok {
			return // killed
		}
		m.applyLocked(decided)
		if decided.OpID == o.OpID {
			break
		}
		m.nextSeq++
	}
	m.px.Done(m.nextSeq)
	m.nextSeq++
}

// waitDecided polls slot seq, (re-)proposing o with growing backoff until
// something is decided there.
func (m *Master) waitDecided(seq int, o op, backoff *time.Duration, maxBackoff time.Duration) (op, bool) {
	for !m.dead.Load() {
		if decided, v := m.px.Status(seq); decided {
			return v.(op), true
		}
		m.px.Start(seq, o)
		time.Sleep(*backoff)
		if *backoff < maxBackoff {
			*backoff *= 2
		}
	}
	return op{}, false
}

// applyLocked applies a decided op to the config history. Caller holds mu.
func (m *Master) applyLocked(o op) {
	cur := m.configs[len(m.configs)-1]
	next := cur.clone()
	next.Num = cur.Num + 1

	switch o.Kind {
	case "Join":
		next.Groups[o.GID] = o.Servers
		m.configs = append(m.configs, allocateShards(next))
	case "Leave":
		delete(next.Groups, o.GID)
		m.configs = append(m.configs, allocateShards(next))
	case "Move":
		next.Shards[o.Shard] = o.GID
		m.configs = append(m.configs, next)
	case "Query":
		// No state change.
	}
}

// Kill shuts the replica down along with its Paxos peer.
func (m *Master) Kill() {
	m.dead.Store(true)
	m.srv.Close()
	m.px.Kill()
}

// SetUnreliable toggles fault injection on both the client-facing listener
// and the underlying Paxos peer. Test hook.
func (m *Master) SetUnreliable(v bool) {
	m.srv.SetUnreliable(v)
	m.px.SetUnreliable(v)
}

// Paxos exposes the underlying peer, for test assertions such as Min()
// advancing once every replica has processed enough requests.
func (m *Master) Paxos() *paxos.Paxos { return m.px }

func (m *Master) dispatch(method string, decode func(any) error) (any, error) {
	switch method {
	case methodJoin:
		var args JoinArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply JoinReply
		m.Join(&args, &reply)
		return &reply, nil
	case methodLeave:
		var args LeaveArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply LeaveReply
		m.Leave(&args, &reply)
		return &reply, nil
	case methodMove:
		var args MoveArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply MoveReply
		m.Move(&args, &reply)
		return &reply, nil
	case methodQuery:
		var args QueryArgs
		if err := decode(&args); err != nil {
			return nil, err
		}
		var reply QueryReply
		m.Query(&args, &reply)
		return &reply, nil
	default:
		return nil, fmt.Errorf("shardmaster: unknown method %q", method)
	}
}
