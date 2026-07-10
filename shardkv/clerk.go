package shardkv

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
	"github.com/Ash-Negi/paxos-go/shardmaster"
)

// Clerk is the sharded KV client. Each call looks up the key's shard,
// finds the replica group that currently owns it via the cached config,
// and tries each server in that group; on a wrong-group response or no
// reply from any server, it refreshes the config from shardmaster and
// retries.
type Clerk struct {
	mu     sync.Mutex // serializes calls: each one mutates the cached config
	sm     *shardmaster.Clerk
	config shardmaster.Config
}

// NewClerk returns a client that talks to the given shardmaster addresses
// to discover which shardkv replicas to use.
func NewClerk(shardmasters []string) *Clerk {
	return &Clerk{sm: shardmaster.NewClerk(shardmasters)}
}

// Get fetches the current value of key ("" if the key does not exist).
func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	requestID := nrand()
	for {
		gid := ck.config.Shards[key2shard(key)]
		for _, srv := range ck.config.Groups[gid] {
			args := &GetArgs{Key: key, RequestID: requestID}
			var reply GetReply
			if rpc.Call(srv, methodGet, args, &reply, dialTimeout, replyTimeout) {
				if reply.Err == OK || reply.Err == ErrNoKey {
					return reply.Value
				}
				if reply.Err == ErrWrongGroup {
					break
				}
			}
		}
		time.Sleep(retryDelay)
		ck.config = ck.sm.Query(-1)
	}
}

// Put writes value to key.
func (ck *Clerk) Put(key, value string) {
	ck.put(key, value, false)
}

// PutHash chains value onto key's current value (see hashchain.Next) and
// returns the previous value.
func (ck *Clerk) PutHash(key, value string) string {
	return ck.put(key, value, true)
}

func (ck *Clerk) put(key, value string, doHash bool) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	requestID := nrand()
	for {
		gid := ck.config.Shards[key2shard(key)]
		for _, srv := range ck.config.Groups[gid] {
			args := &PutArgs{Key: key, Value: value, DoHash: doHash, RequestID: requestID}
			var reply PutReply
			if rpc.Call(srv, methodPut, args, &reply, dialTimeout, replyTimeout) {
				if reply.Err == OK {
					return reply.PreviousValue
				}
				if reply.Err == ErrWrongGroup {
					break
				}
			}
		}
		time.Sleep(retryDelay)
		ck.config = ck.sm.Query(-1)
	}
}

func nrand() int64 {
	return rand.Int64N(1 << 62)
}
