package shardkv_test

// Adapted from the MIT 6.824 shardkv test suite.

import (
	"hash/fnv"
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ash-Negi/paxos-go/shardkv"
	"github.com/Ash-Negi/paxos-go/shardmaster"
)

const (
	nMasters  = 3
	nGroups   = 3
	nReplicas = 3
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

func nextValue(prev, val string) string {
	h := fnv.New32a()
	h.Write([]byte(prev + val))
	return strconv.FormatUint(uint64(h.Sum32()), 10)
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

type cluster struct {
	smAddrs []string
	sma     []*shardmaster.Master
	gids    []int64
	ha      [][]string          // [group][replica] client-facing addrs
	sa      [][]*shardkv.Server // [group][replica]
}

func (c *cluster) cleanup() {
	for _, row := range c.sa {
		for _, s := range row {
			if s != nil {
				s.Kill()
			}
		}
	}
	for _, m := range c.sma {
		if m != nil {
			m.Kill()
		}
	}
}

func setup(t *testing.T, unreliable bool) *cluster {
	t.Helper()
	c := &cluster{}
	c.smAddrs = freeAddrs(t, nMasters)
	smPaxos := freeAddrs(t, nMasters)
	c.sma = make([]*shardmaster.Master, nMasters)
	for i := range c.sma {
		m, err := shardmaster.NewMaster(c.smAddrs, smPaxos, i)
		if err != nil {
			t.Fatalf("starting master %d: %v", i, err)
		}
		c.sma[i] = m
	}

	c.gids = make([]int64, nGroups)
	c.ha = make([][]string, nGroups)
	c.sa = make([][]*shardkv.Server, nGroups)
	for g := 0; g < nGroups; g++ {
		c.gids[g] = int64(100 + g)
		c.ha[g] = freeAddrs(t, nReplicas)
		paxosForGroup := freeAddrs(t, nReplicas)
		c.sa[g] = make([]*shardkv.Server, nReplicas)
		for j := 0; j < nReplicas; j++ {
			s, err := shardkv.NewServer(c.gids[g], c.smAddrs, c.ha[g], paxosForGroup, j)
			if err != nil {
				t.Fatalf("starting group %d replica %d: %v", g, j, err)
			}
			s.SetUnreliable(unreliable)
			c.sa[g][j] = s
		}
	}

	t.Cleanup(c.cleanup)
	return c
}

// ---- tests --------------------------------------------------------------

func TestBasic(t *testing.T) {
	c := setup(t, false)
	mck := shardmaster.NewClerk(c.smAddrs)
	mck.Join(c.gids[0], c.ha[0])

	ck := shardkv.NewClerk(c.smAddrs)

	ck.Put("a", "x")
	if v := ck.PutHash("a", "b"); v != "x" {
		t.Fatalf("PutHash previous value = %q, want %q", v, "x")
	}
	want := nextValue("x", "b")
	if got := ck.Get("a"); got != want {
		t.Fatalf("Get(a) = %q, want %q", got, want)
	}

	rng := rand.New(rand.NewPCG(42, 0))
	keys := make([]string, 10)
	vals := make([]string, 10)
	for i := range keys {
		keys[i] = strconv.Itoa(int(rng.Int32()))
		vals[i] = strconv.Itoa(int(rng.Int32()))
		ck.Put(keys[i], vals[i])
	}

	for g := 1; g < len(c.gids); g++ {
		mck.Join(c.gids[g], c.ha[g])
		time.Sleep(time.Second)
		for i := range keys {
			if got := ck.Get(keys[i]); got != vals[i] {
				t.Fatalf("joining g=%d k=%s: got %q want %q", g, keys[i], got, vals[i])
			}
			vals[i] = strconv.Itoa(int(rng.Int32()))
			ck.Put(keys[i], vals[i])
		}
	}

	for g := 0; g < len(c.gids)-1; g++ {
		mck.Leave(c.gids[g])
		time.Sleep(time.Second)
		for i := range keys {
			if got := ck.Get(keys[i]); got != vals[i] {
				t.Fatalf("leaving g=%d k=%s: got %q want %q", g, keys[i], got, vals[i])
			}
			vals[i] = strconv.Itoa(int(rng.Int32()))
			ck.Put(keys[i], vals[i])
		}
	}
}

func TestMove(t *testing.T) {
	c := setup(t, false)
	mck := shardmaster.NewClerk(c.smAddrs)
	mck.Join(c.gids[0], c.ha[0])

	ck := shardkv.NewClerk(c.smAddrs)

	for i := 0; i < shardmaster.NShards; i++ {
		s := string(rune('0' + i))
		ck.Put(s, s)
	}

	mck.Join(c.gids[1], c.ha[1])
	time.Sleep(5 * time.Second)

	for i := 0; i < shardmaster.NShards; i++ {
		s := string(rune('0' + i))
		if got := ck.Get(s); got != s {
			t.Fatalf("missing key/value after Join: Get(%q) = %q, want %q", s, got, s)
		}
	}

	// Kill group 0's replicas: the shards it still owned become
	// unreachable, so only shards already handed off to group 1 should
	// still answer. The workers below are intentionally not waited on —
	// half of them are stuck forever against the now-dead group, mirroring
	// the reference test's daemon-thread approach.
	for _, s := range c.sa[0] {
		s.Kill()
	}

	var ok atomic.Int32
	var wrongValue atomic.Bool
	for i := 0; i < shardmaster.NShards; i++ {
		s := string(rune('0' + i))
		go func() {
			myck := shardkv.NewClerk(c.smAddrs)
			if v := myck.Get(s); v == s {
				ok.Add(1)
			} else {
				wrongValue.Store(true)
			}
		}()
	}
	time.Sleep(10 * time.Second)
	if wrongValue.Load() {
		t.Fatal("a Move worker got the wrong value")
	}

	count := int(ok.Load())
	lo := shardmaster.NShards / 3
	hi := 2 * (shardmaster.NShards / 3)
	if count <= lo || count >= hi {
		t.Fatalf("%d keys worked after killing 1/2 of groups; wanted between %d and %d", count, lo+1, hi-1)
	}
}

func TestLimp(t *testing.T) {
	c := setup(t, false)
	mck := shardmaster.NewClerk(c.smAddrs)
	mck.Join(c.gids[0], c.ha[0])

	ck := shardkv.NewClerk(c.smAddrs)
	ck.Put("a", "b")
	if got := ck.Get("a"); got != "b" {
		t.Fatalf("Get(a) = %q, want %q", got, "b")
	}

	rng := rand.New(rand.NewPCG(17, 0))
	// Kill one random replica per group.
	for _, group := range c.sa {
		group[rng.IntN(len(group))].Kill()
	}

	keys := make([]string, 10)
	vals := make([]string, 10)
	for i := range keys {
		keys[i] = strconv.Itoa(int(rng.Int32()))
		vals[i] = strconv.Itoa(int(rng.Int32()))
		ck.Put(keys[i], vals[i])
	}

	for g := 1; g < len(c.gids); g++ {
		mck.Join(c.gids[g], c.ha[g])
		time.Sleep(time.Second)
		for i := range keys {
			if got := ck.Get(keys[i]); got != vals[i] {
				t.Fatalf("joining g=%d k=%s: got %q want %q", g, keys[i], got, vals[i])
			}
			vals[i] = strconv.Itoa(int(rng.Int32()))
			ck.Put(keys[i], vals[i])
		}
	}

	for g := 0; g < len(c.gids)-1; g++ {
		mck.Leave(c.gids[g])
		time.Sleep(2 * time.Second)
		for _, s := range c.sa[g] {
			s.Kill()
		}
		for i := range keys {
			if got := ck.Get(keys[i]); got != vals[i] {
				t.Fatalf("leaving g=%d k=%s: got %q want %q", g, keys[i], got, vals[i])
			}
			vals[i] = strconv.Itoa(int(rng.Int32()))
			ck.Put(keys[i], vals[i])
		}
	}
}

func TestConcurrent(t *testing.T) {
	doConcurrent(t, false)
}

func TestConcurrentUnreliable(t *testing.T) {
	doConcurrent(t, true)
}

func doConcurrent(t *testing.T, unreliable bool) {
	c := setup(t, unreliable)
	mck := shardmaster.NewClerk(c.smAddrs)
	for g := range c.gids {
		mck.Join(c.gids[g], c.ha[g])
	}

	const npara = 11
	var wg sync.WaitGroup
	for i := 0; i < npara; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := shardkv.NewClerk(c.smAddrs)
			mymck := shardmaster.NewClerk(c.smAddrs)
			key := strconv.Itoa(i)
			last := ""
			rng := rand.New(rand.NewPCG(uint64(i)*31+7, 0))
			for iter := 0; iter < 3; iter++ {
				nv := strconv.Itoa(int(rng.Int32()))
				v := ck.PutHash(key, nv)
				if v != last {
					t.Errorf("PutHash(%s) expected %q got %q", key, last, v)
					return
				}
				last = nextValue(last, nv)
				if v := ck.Get(key); v != last {
					t.Errorf("Get(%s) expected %q got %q", key, last, v)
					return
				}
				mymck.Move(rng.IntN(shardmaster.NShards), c.gids[rng.IntN(len(c.gids))])
				time.Sleep(time.Duration(rng.IntN(30)) * time.Millisecond)
			}
		}()
	}
	waitTimeout(t, &wg, 180*time.Second, "concurrent workers timed out (unreliable="+strconv.FormatBool(unreliable)+")")
}
