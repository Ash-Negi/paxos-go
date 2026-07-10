package shardmaster

// allocateShards rebalances config's shards across its groups so each ends
// up with floor(NShards/G) or ceil(NShards/G) shards, moving as few shards
// as possible: a shard already correctly assigned is left alone, and only
// shards belonging to over- or under-supplied groups move. Called after
// every Join or Leave, never after Move (which sets one shard directly).
func allocateShards(config Config) Config {
	g := len(config.Groups)
	if g == 0 {
		return config
	}

	perGroup := NShards / g
	extra := NShards % g

	count := make(map[int64]int, g)
	for gid := range config.Groups {
		count[gid] = 0
	}

	// Tally current shards per group; clear any pointing at a group that
	// no longer exists.
	for i, gid := range config.Shards {
		if gid == 0 {
			continue
		}
		if _, ok := config.Groups[gid]; !ok {
			config.Shards[i] = 0
			continue
		}
		count[gid]++
	}

	// Trim over-supplied groups back down to their fair share, freeing
	// the excess shards to be picked up in the next pass.
	for gid, n := range count {
		if n == 0 || gid == 0 {
			continue
		}
		if n == perGroup+1 && extra > 0 {
			extra--
			continue
		}
		if n > perGroup {
			remove := n - perGroup
			if extra > 0 && remove > 0 {
				remove--
				extra--
			}
			for i := 0; i < NShards && remove > 0; i++ {
				if config.Shards[i] == gid {
					config.Shards[i] = 0
					remove--
				}
			}
		}
	}

	// Top up under-supplied groups from the now-unassigned shards.
	for gid := range config.Groups {
		n := count[gid]
		if n < perGroup || (n == perGroup && extra > 0) {
			add := perGroup - n
			if extra > 0 {
				add++
				extra--
			}
			for i := 0; i < NShards && add > 0; i++ {
				if config.Shards[i] == 0 {
					config.Shards[i] = gid
					add--
				}
			}
		}
	}

	return config
}
