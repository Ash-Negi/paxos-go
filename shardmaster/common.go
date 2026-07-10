package shardmaster

import "encoding/gob"

// Method names on the wire.
const (
	methodJoin  = "ShardMaster.Join"
	methodLeave = "ShardMaster.Leave"
	methodMove  = "ShardMaster.Move"
	methodQuery = "ShardMaster.Query"
)

// JoinArgs registers a new replica group.
type JoinArgs struct {
	GID     int64
	Servers []string
}

// JoinReply carries no data; success is the RPC completing at all.
type JoinReply struct{}

// LeaveArgs removes a replica group.
type LeaveArgs struct{ GID int64 }

// LeaveReply carries no data.
type LeaveReply struct{}

// MoveArgs reassigns one shard directly, bypassing rebalancing.
type MoveArgs struct {
	Shard int
	GID   int64
}

// MoveReply carries no data.
type MoveReply struct{}

// QueryArgs asks for configuration Num, or the latest if Num is -1 or
// beyond the known history.
type QueryArgs struct{ Num int }

// QueryReply carries the requested configuration.
type QueryReply struct{ Config Config }

// op is the value proposed to Paxos for every Join/Leave/Move/Query. One
// type covers all four kinds so each Paxos slot holds a single concrete
// value; fields irrelevant to a given Kind are left zero. Only OpID is
// ever compared — see master.go's execute.
type op struct {
	OpID    int64
	Kind    string // "Join", "Leave", "Move", "Query"
	GID     int64
	Servers []string
	Shard   int
	Num     int // for Query
}

func init() {
	// op travels inside an interface-typed field of paxos messages.
	gob.Register(op{})
}
