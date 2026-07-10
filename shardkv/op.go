package shardkv

import (
	"encoding/gob"

	"github.com/Ash-Negi/paxos-go/shardmaster"
)

// op is the value proposed to Paxos for every operation a replica group's
// log orders: client requests, local reconfiguration, and incoming shard
// transfers. One type covers all five kinds so each Paxos slot holds a
// single concrete value; fields irrelevant to a given Kind are left zero.
//
// Dedup and "is this decided slot our own op" both key off OpID alone —
// the struct also carries slices and maps (ShardData, ShardsToSend), which
// aren't comparable with ==, so OpID is the only field ever compared.
type op struct {
	OpID  int64
	Kind  string // "Get", "Put", "PutHash", "Config", "Receive"
	Key   string
	Value string

	// Config
	Num            int
	ShardOwnership [shardmaster.NShards]bool
	StaleShards    [shardmaster.NShards]bool
	ShardsToSend   map[int64][]int // gid -> shard indices

	// Receive
	ShardData         [shardmaster.NShards]map[string]string
	ShardsBeingCopied []int
	CachedResults     map[int64]string
}

func clientOp(id int64, kind, key, value string) op {
	return op{OpID: id, Kind: kind, Key: key, Value: value}
}

func configOp(id int64, num int, ownership, stale [shardmaster.NShards]bool, toSend map[int64][]int) op {
	return op{OpID: id, Kind: "Config", Num: num, ShardOwnership: ownership, StaleShards: stale, ShardsToSend: toSend}
}

func receiveOp(id int64, num int, data [shardmaster.NShards]map[string]string, shards []int, cached map[int64]string) op {
	return op{OpID: id, Kind: "Receive", Num: num, ShardData: data, ShardsBeingCopied: shards, CachedResults: cached}
}

func init() {
	// op travels inside an interface-typed field of paxos messages.
	gob.Register(op{})
}
