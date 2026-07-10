// Package shardmaster implements a small Paxos-replicated service that
// assigns shards of a keyspace to replica groups. shardkv servers query it
// to learn which group owns which shard; Join/Leave/Move change the
// assignment. The master's own state — the config history — is itself
// kept consistent across its replicas by running every request through a
// paxos log, the same pattern kvstore uses for key/value state.
package shardmaster

// NShards is the number of shards the keyspace is split into. Fixed at
// compile time, matching the MIT 6.824 reference this was ported from.
const NShards = 10

// Config is one shard assignment. Config 0 is the initial configuration:
// no groups, every shard unassigned (GID 0). Each Join/Leave/Move produces
// a new Config with Num one higher than the last; the master keeps the
// full history so Clerks can query past configurations.
type Config struct {
	Num    int
	Shards [NShards]int64     // Shards[i] = GID owning shard i, 0 = unassigned
	Groups map[int64][]string // GID -> replica addresses
}

// clone returns a deep copy: the caller can freely mutate the result
// without affecting this Config or any earlier one sharing its history.
// Shards is a fixed-size array and copies by value automatically; Groups
// is a map and needs an explicit copy, one level deep, since each group's
// server list is itself a mutable slice.
func (c Config) clone() Config {
	next := c
	next.Groups = make(map[int64][]string, len(c.Groups))
	for gid, servers := range c.Groups {
		next.Groups[gid] = append([]string(nil), servers...)
	}
	return next
}
