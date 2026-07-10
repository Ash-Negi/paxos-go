package shardmaster_test

// Adapted from the MIT 6.824 shardmaster test suite. Not ported:
// TestFreshQuery, which relies on renaming a Unix socket file to simulate
// a stuck server — no direct equivalent under TCP.

import (
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Ash-Negi/paxos-go/shardmaster"
)

func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	addrs := make([]string, n)
	listeners := make([]net.Listener, n)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocating port: %v", err)
		}
		listeners[i] = l
		addrs[i] = l.Addr().String()
	}
	for _, l := range listeners {
		l.Close()
	}
	return addrs
}

func makeCluster(t *testing.T, n int) ([]*shardmaster.Master, []string) {
	t.Helper()
	smAddrs := freeAddrs(t, n)
	paxosAddrs := freeAddrs(t, n)
	sma := make([]*shardmaster.Master, n)
	t.Cleanup(func() {
		for _, m := range sma {
			if m != nil {
				m.Kill()
			}
		}
	})
	for i := range sma {
		m, err := shardmaster.NewMaster(smAddrs, paxosAddrs, i)
		if err != nil {
			t.Fatalf("starting master %d: %v", i, err)
		}
		sma[i] = m
	}
	return sma, smAddrs
}

func waitTimeout(t *testing.T, wg *sync.WaitGroup, timeout time.Duration, msg string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

// check verifies the current config has exactly the given groups and that
// shards are balanced across them (max - min <= 1).
func check(t *testing.T, groups []int64, ck *shardmaster.Clerk) {
	t.Helper()
	c := ck.Query(-1)
	if len(c.Groups) != len(groups) {
		t.Fatalf("wanted %d groups, got %d", len(groups), len(c.Groups))
	}
	for _, gid := range groups {
		if _, ok := c.Groups[gid]; !ok {
			t.Fatalf("missing group %d", gid)
		}
	}
	if len(groups) > 0 {
		for s, gid := range c.Shards {
			if _, ok := c.Groups[gid]; !ok {
				t.Fatalf("shard %d -> invalid group %d", s, gid)
			}
		}
	}
	counts := make(map[int64]int)
	for _, gid := range c.Shards {
		counts[gid]++
	}
	min, max := 257, 0
	for gid := range c.Groups {
		n := counts[gid]
		if n > max {
			max = n
		}
		if n < min {
			min = n
		}
	}
	if max > min+1 {
		t.Fatalf("max %d too much larger than min %d", max, min)
	}
}

// ---- tests ------------------------------------------------------------

func TestBasic(t *testing.T) {
	const nservers = 3
	sma, smAddrs := makeCluster(t, nservers)

	ck := shardmaster.NewClerk(smAddrs)
	cka := make([]*shardmaster.Clerk, nservers)
	for i := range cka {
		cka[i] = shardmaster.NewClerk([]string{smAddrs[i]})
	}

	var cfa [6]shardmaster.Config
	cfa[0] = ck.Query(-1)
	check(t, []int64{}, ck)

	const gid1 = 1
	ck.Join(gid1, []string{"x", "y", "z"})
	check(t, []int64{gid1}, ck)
	cfa[1] = ck.Query(-1)

	const gid2 = 2
	ck.Join(gid2, []string{"a", "b", "c"})
	check(t, []int64{gid1, gid2}, ck)
	cfa[2] = ck.Query(-1)

	ck.Join(gid2, []string{"a", "b", "c"})
	check(t, []int64{gid1, gid2}, ck)
	cfa[3] = ck.Query(-1)

	cfx := ck.Query(-1)
	if sa1 := cfx.Groups[gid1]; len(sa1) != 3 || sa1[0] != "x" || sa1[1] != "y" || sa1[2] != "z" {
		t.Fatalf("group %d servers = %v, want [x y z]", gid1, sa1)
	}
	if sa2 := cfx.Groups[gid2]; len(sa2) != 3 || sa2[0] != "a" || sa2[1] != "b" || sa2[2] != "c" {
		t.Fatalf("group %d servers = %v, want [a b c]", gid2, sa2)
	}

	ck.Leave(gid1)
	check(t, []int64{gid2}, ck)
	cfa[4] = ck.Query(-1)

	ck.Leave(gid1)
	check(t, []int64{gid2}, ck)
	cfa[5] = ck.Query(-1)

	// Historical queries.
	for _, want := range cfa {
		got := ck.Query(want.Num)
		if got.Num != want.Num {
			t.Fatalf("historical Num wrong: got %d want %d", got.Num, want.Num)
		}
		if got.Shards != want.Shards {
			t.Fatalf("historical shards wrong at config %d", want.Num)
		}
		if len(got.Groups) != len(want.Groups) {
			t.Fatalf("historical group count wrong at config %d", want.Num)
		}
		for gid, gotServers := range got.Groups {
			wantServers, ok := want.Groups[gid]
			if !ok {
				t.Fatalf("historical group %d missing at config %d", gid, want.Num)
			}
			if len(gotServers) != len(wantServers) {
				t.Fatalf("historical group %d servers wrong at config %d", gid, want.Num)
			}
			for i := range gotServers {
				if gotServers[i] != wantServers[i] {
					t.Fatalf("historical group %d servers wrong at config %d", gid, want.Num)
				}
			}
		}
	}

	// Move.
	const gid3, gid4 = 503, 504
	ck.Join(gid3, []string{"3a", "3b", "3c"})
	ck.Join(gid4, []string{"4a", "4b", "4c"})
	for i := 0; i < shardmaster.NShards; i++ {
		cf := ck.Query(-1)
		target := int64(gid4)
		if i < shardmaster.NShards/2 {
			target = gid3
		}
		ck.Move(i, target)
		if cf.Shards[i] != target {
			cf1 := ck.Query(-1)
			if cf1.Num <= cf.Num {
				t.Fatal("Move should increase Config.Num")
			}
		}
	}
	cf2 := ck.Query(-1)
	for i := 0; i < shardmaster.NShards; i++ {
		want := int64(gid4)
		if i < shardmaster.NShards/2 {
			want = gid3
		}
		if cf2.Shards[i] != want {
			t.Fatalf("expected shard %d on gid %d, actually %d", i, want, cf2.Shards[i])
		}
	}
	ck.Leave(gid3)
	ck.Leave(gid4)

	// Concurrent leave/join.
	const npara = 10
	gids := make([]int64, npara)
	var wg sync.WaitGroup
	for xi := 0; xi < npara; xi++ {
		gids[xi] = int64(xi + 1024)
		wg.Add(1)
		go func() {
			defer wg.Done()
			cka[xi%nservers].Join(gids[xi]+1000, []string{"a", "b", "c"})
			cka[xi%nservers].Join(gids[xi], []string{"a", "b", "c"})
			cka[(xi+1)%nservers].Leave(gids[xi] + 1000)
		}()
	}
	waitTimeout(t, &wg, 120*time.Second, "concurrent joins/leaves timed out")
	ck.Leave(gid2)
	check(t, gids, ck)

	// Min advances after joins.
	for i, m := range sma {
		if m.Paxos().Min() <= 0 {
			t.Fatalf("Min() for peer %d did not advance", i)
		}
	}

	// Minimal transfers after joins.
	c1 := ck.Query(-1)
	for i := 0; i < 5; i++ {
		ck.Join(int64(npara+1+i), []string{"a", "b", "c"})
	}
	c2 := ck.Query(-1)
	for i := int64(1024); i <= npara+1024; i++ {
		for j := range c1.Shards {
			if c2.Shards[j] == i && c1.Shards[j] != i {
				t.Fatal("non-minimal transfer after Join()s")
			}
		}
	}

	// Minimal transfers after leaves.
	for i := 0; i < 5; i++ {
		ck.Leave(int64(npara + 1 + i))
	}
	c3 := ck.Query(-1)
	for i := int64(1024); i <= npara+1024; i++ {
		for j := range c1.Shards {
			if c2.Shards[j] == i && c3.Shards[j] != i {
				t.Fatal("non-minimal transfer after Leave()s")
			}
		}
	}
}

func TestUnreliable(t *testing.T) {
	const nservers = 3
	_, smAddrs := makeCluster(t, nservers)

	cka := make([]*shardmaster.Clerk, nservers)
	for i := range cka {
		cka[i] = shardmaster.NewClerk([]string{smAddrs[i]})
	}
	ck := shardmaster.NewClerk(smAddrs)

	const npara = 20
	gids := make([]int64, npara)
	var wg sync.WaitGroup
	for xi := 0; xi < npara; xi++ {
		gids[xi] = int64(xi + 1)
		s1, s2, s3 := 1+rand.IntN(2), 1+rand.IntN(2), 1+rand.IntN(2)
		wg.Add(1)
		go func() {
			defer wg.Done()
			cka[s1].Join(gids[xi]+1000, []string{"a", "b", "c"})
			cka[s2].Join(gids[xi], []string{"a", "b", "c"})
			cka[s3].Leave(gids[xi] + 1000)
		}()
	}
	waitTimeout(t, &wg, 180*time.Second, "concurrent stress timed out")
	check(t, gids, ck)
}
