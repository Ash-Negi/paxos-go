// Package shardkv is a key/value store sharded across multiple independent
// Paxos-replicated groups, with shard assignment managed by shardmaster.
// Each replica group runs its own paxos log; a background loop in every
// Server polls shardmaster for reconfigurations and ships shard data to
// the new owner when one occurs.
package shardkv

import (
	"time"

	"github.com/Ash-Negi/paxos-go/shardmaster"
)

// Err values carried in RPC replies.
const (
	OK            = "OK"
	ErrNoKey      = "ErrNoKey"
	ErrWrongGroup = "ErrWrongGroup"
)

// Method names on the wire.
const (
	methodGet        = "ShardKV.Get"
	methodPut        = "ShardKV.Put"
	methodLoadShards = "ShardKV.LoadShards"
)

const (
	dialTimeout = time.Second
	// Generous: a server holds its lock through an entire Paxos round, so
	// under contention or an unreliable network a reply can take seconds.
	replyTimeout = 30 * time.Second
	retryDelay   = 100 * time.Millisecond
)

// GetArgs asks a server to read Key.
type GetArgs struct {
	Key       string
	RequestID int64
}

// GetReply carries the value, or Err == ErrWrongGroup if this replica
// doesn't currently own Key's shard.
type GetReply struct {
	Err   string
	Value string
}

// PutArgs asks a server to write Key. With DoHash set, the stored value
// becomes hashchain.Next(old, Value) and the reply carries the old value.
type PutArgs struct {
	Key       string
	Value     string
	DoHash    bool
	RequestID int64
}

// PutReply carries the previous value for DoHash puts.
type PutReply struct {
	Err           string
	PreviousValue string
}

// SendArgs carries a shard handoff from the group giving up ownership to
// the group taking it on. It ships the sender's entire kvstore array, even
// though only the shards named in ShardsBeingCopied are used — matching
// the MIT 6.824 reference wire format this was ported from.
type SendArgs struct {
	ShardData         [shardmaster.NShards]map[string]string
	ShardsBeingCopied []int
	Num               int
	RequestID         int64
	CachedResults     map[int64]string
}

// SendReply reports OK once the shards are applied, or ErrWrongGroup if
// the receiver has already moved past this config.
type SendReply struct {
	Err string
}

// key2shard picks a key's shard: the first byte of the key, mod NShards.
// Fixed by the tests this was ported from — not a tunable.
func key2shard(key string) int {
	if key == "" {
		return 0
	}
	return int(key[0]) % shardmaster.NShards
}
