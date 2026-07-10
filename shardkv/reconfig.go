package shardkv

import (
	"time"

	"github.com/Ash-Negi/paxos-go/internal/rpc"
	"github.com/Ash-Negi/paxos-go/shardmaster"
)

const tickInterval = 250 * time.Millisecond

// runTick polls shardmaster for the next configuration and, once one
// exists, drives this replica group through it via Paxos. Runs for the
// life of the server.
func (s *Server) runTick() {
	for !s.dead.Load() {
		s.tick()
		time.Sleep(tickInterval)
	}
}

// tick checks for a newer configuration and, if one exists, proposes a
// Config op that records this replica's new shard ownership and which
// shards need to move where. processedConfig is only ever touched by this
// goroutine, so reading it here without the lock is safe.
func (s *Server) tick() {
	config := s.sm.Query(s.processedConfig + 1)
	if config.Num <= s.processedConfig {
		return
	}

	var ownership, stale [shardmaster.NShards]bool
	sendPlan := make(map[int64][]int)

	s.mu.Lock()
	defer s.mu.Unlock()

	for shard, owner := range config.Shards {
		if owner == s.gid {
			ownership[shard] = true
			continue
		}
		stale[shard] = true
		if s.owned[shard] {
			sendPlan[owner] = append(sendPlan[owner], shard)
		}
	}

	// Bootstrap: this is the very first config and we already own
	// everything in it — mark every shard live without waiting on a
	// transfer, since there's no prior owner to transfer from.
	if config.Num == 1 && config.Shards[0] == s.gid {
		for i := range s.owned {
			s.owned[i] = true
			s.stale[i] = false
		}
	}
	s.groups = config.Groups

	if config.Num > s.num {
		s.applyOperation(configOp(nrand(), config.Num, ownership, stale, sendPlan))
		s.processedConfig = config.Num
	}
}

// dispatchShards ships shards to their new owners in the background,
// retrying against each server in the target group until one acknowledges
// or reports the group has already moved past this transfer. Caller holds
// mu; it snapshots what it needs before launching goroutines so the
// transfer doesn't race the next apply.
func (s *Server) dispatchShards(sendPlan map[int64][]int, configNum int, opID int64) {
	if len(sendPlan) == 0 {
		return
	}

	var snapshot [shardmaster.NShards]map[string]string
	for i, m := range s.kvstore {
		clone := make(map[string]string, len(m))
		for k, v := range m {
			clone[k] = v
		}
		snapshot[i] = clone
	}
	cached := make(map[int64]string, len(s.applied))
	for k, v := range s.applied {
		cached[k] = v
	}
	// s.groups is only ever reassigned wholesale (never mutated in place),
	// so aliasing the current map into the goroutine below is safe even
	// after tick() later points s.groups at a different map.
	groups := s.groups

	for targetGID, shards := range sendPlan {
		servers := groups[targetGID]
		if len(servers) == 0 {
			continue
		}
		args := &SendArgs{
			ShardData:         snapshot,
			ShardsBeingCopied: shards,
			Num:               configNum,
			RequestID:         opID,
			CachedResults:     cached,
		}
		go s.sendShards(servers, args)
	}
}

func (s *Server) sendShards(servers []string, args *SendArgs) {
	for !s.dead.Load() {
		for _, srv := range servers {
			var reply SendReply
			if rpc.Call(srv, methodLoadShards, args, &reply, dialTimeout, replyTimeout) {
				if reply.Err == OK || reply.Err == ErrWrongGroup {
					return
				}
			}
		}
		time.Sleep(retryDelay)
	}
}
