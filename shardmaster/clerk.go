package shardmaster

import (
	"math/rand/v2"
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
)

const (
	clerkDialTimeout  = time.Second
	clerkReplyTimeout = 30 * time.Second
	retryDelay        = 100 * time.Millisecond
)

// Clerk is the shardmaster client. Each call cycles through the configured
// replicas until one responds.
type Clerk struct {
	servers []string
}

// NewClerk returns a client that talks to the given shardmaster addresses.
func NewClerk(servers []string) *Clerk {
	return &Clerk{servers: servers}
}

// Query returns configuration num, or the latest if num is -1.
func (ck *Clerk) Query(num int) Config {
	args := &QueryArgs{Num: num}
	for {
		for _, srv := range ck.servers {
			var reply QueryReply
			if rpc.Call(srv, methodQuery, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return reply.Config
			}
		}
		time.Sleep(retryDelay)
	}
}

// Join registers gid as a replica group reachable at servers.
func (ck *Clerk) Join(gid int64, servers []string) {
	args := &JoinArgs{GID: gid, Servers: servers}
	for {
		for _, srv := range ck.servers {
			var reply JoinReply
			if rpc.Call(srv, methodJoin, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return
			}
		}
		time.Sleep(retryDelay)
	}
}

// Leave removes gid.
func (ck *Clerk) Leave(gid int64) {
	args := &LeaveArgs{GID: gid}
	for {
		for _, srv := range ck.servers {
			var reply LeaveReply
			if rpc.Call(srv, methodLeave, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return
			}
		}
		time.Sleep(retryDelay)
	}
}

// Move assigns shard directly to gid, bypassing rebalancing.
func (ck *Clerk) Move(shard int, gid int64) {
	args := &MoveArgs{Shard: shard, GID: gid}
	for {
		for _, srv := range ck.servers {
			var reply MoveReply
			if rpc.Call(srv, methodMove, args, &reply, clerkDialTimeout, clerkReplyTimeout) {
				return
			}
		}
		time.Sleep(retryDelay)
	}
}

func nrand() int64 {
	return rand.Int64N(1 << 62)
}
