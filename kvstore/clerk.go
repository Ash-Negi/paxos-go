package kvstore

import (
	"math/rand/v2"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
)

// Clerk is the client. Each call cycles through the configured servers
// until one replies. Retries reuse the call's request ID, so a Put that was
// applied but whose reply got lost is deduplicated by the server rather
// than applied twice.
type Clerk struct {
	servers []string
}

const (
	clerkDialTimeout = time.Second
	// The server holds its lock through an entire Paxos round, so under
	// contention or an unreliable network a reply can take many seconds.
	clerkReplyTimeout = 30 * time.Second
)

// NewClerk returns a client that talks to the given kv server addresses.
func NewClerk(servers []string) *Clerk {
	return &Clerk{servers: servers}
}

// Get fetches the current value of key ("" if the key does not exist).
// It retries until some server replies.
func (ck *Clerk) Get(key string) string {
	args := &GetArgs{Key: key, RequestID: nrand()}
	for {
		for _, srv := range ck.servers {
			var reply GetReply
			if rpc.Call(srv, methodGet, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return reply.Value
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Put writes value to key, retrying until some server replies.
func (ck *Clerk) Put(key, value string) {
	ck.put(key, value, false)
}

// PutHash chains value onto the key's current value (see hashChain) and
// returns the previous value. The chain makes lost-reply retries visible:
// applying the same PutHash twice yields a different previous value.
func (ck *Clerk) PutHash(key, value string) string {
	return ck.put(key, value, true)
}

func (ck *Clerk) put(key, value string, doHash bool) string {
	args := &PutArgs{Key: key, Value: value, DoHash: doHash, RequestID: nrand()}
	for {
		for _, srv := range ck.servers {
			var reply PutReply
			if rpc.Call(srv, methodPut, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return reply.PreviousValue
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// nrand returns a random 62-bit request ID. With ~2^62 values, collisions
// between concurrent client calls are not a practical concern.
func nrand() int64 {
	return rand.Int64N(1 << 62)
}
