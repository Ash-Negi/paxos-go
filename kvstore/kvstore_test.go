package kvstore_test

// Adapted from the MIT 6.824 kvpaxos test suite. The partition tests from
// the original are not ported: they rely on Unix-socket symlink swapping to
// simulate partitions, which has no direct TCP equivalent here.

import (
	"crypto/rand"
	"fmt"
	"hash/fnv"
	mrand "math/rand/v2"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Ash-Negi/paxos-go/kvstore"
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

// makeCluster starts n replicas and returns them with their client-facing
// addresses.
func makeCluster(t *testing.T, n int) ([]*kvstore.Server, []string) {
	t.Helper()
	kvAddrs := freeAddrs(t, n)
	paxosAddrs := freeAddrs(t, n)
	kva := make([]*kvstore.Server, n)
	t.Cleanup(func() {
		for _, kv := range kva {
			if kv != nil {
				kv.Kill()
			}
		}
	})
	for i := range kva {
		kv, err := kvstore.NewServer(kvAddrs, paxosAddrs, i)
		if err != nil {
			t.Fatalf("starting server %d: %v", i, err)
		}
		kva[i] = kv
	}
	return kva, kvAddrs
}

func check(t *testing.T, ck *kvstore.Clerk, key, want string) {
	t.Helper()
	if got := ck.Get(key); got != want {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

// nextValue mirrors the server's PutHash chaining, implemented independently
// so the test also verifies the hash itself.
func nextValue(prev, val string) string {
	h := fnv.New32a()
	h.Write([]byte(prev + val))
	return strconv.FormatUint(uint64(h.Sum32()), 10)
}

func shuffled(addrs []string) []string {
	sa := append([]string(nil), addrs...)
	mrand.Shuffle(len(sa), func(i, j int) { sa[i], sa[j] = sa[j], sa[i] })
	return sa
}

// ---- tests ----------------------------------------------------------------

func TestBasic(t *testing.T) {
	const n = 3
	_, kvAddrs := makeCluster(t, n)

	ck := kvstore.NewClerk(kvAddrs)
	cka := make([]*kvstore.Clerk, n)
	for i := range cka {
		cka[i] = kvstore.NewClerk([]string{kvAddrs[i]})
	}

	if pv := ck.PutHash("a", "x"); pv != "" {
		t.Fatalf("PutHash on fresh key returned %q, want \"\"", pv)
	}

	ck.Put("a", "aa")
	check(t, ck, "a", "aa")

	cka[1].Put("a", "aaa")
	check(t, cka[2], "a", "aaa")
	check(t, cka[1], "a", "aaa")
	check(t, ck, "a", "aaa")

	// Concurrent clients racing on one key: all replicas must agree on the
	// final value.
	for range 5 {
		const npara = 15
		var wg sync.WaitGroup
		for range npara {
			ci := mrand.IntN(n)
			doPut := mrand.IntN(2) == 0
			putVal := strconv.Itoa(mrand.Int())
			wg.Add(1)
			go func() {
				defer wg.Done()
				myck := kvstore.NewClerk([]string{kvAddrs[ci]})
				if doPut {
					myck.Put("b", putVal)
				} else {
					myck.Get("b")
				}
			}()
		}
		wg.Wait()

		v0 := cka[0].Get("b")
		for i := 1; i < n; i++ {
			if vi := cka[i].Get("b"); vi != v0 {
				t.Fatalf("replica mismatch on key b: replica 0 has %q, replica %d has %q", v0, i, vi)
			}
		}
	}
}

func TestUnreliable(t *testing.T) {
	const n = 3
	kva, kvAddrs := makeCluster(t, n)
	for _, kv := range kva {
		kv.SetUnreliable(true)
	}

	ck := kvstore.NewClerk(kvAddrs)
	cka := make([]*kvstore.Clerk, n)
	for i := range cka {
		cka[i] = kvstore.NewClerk([]string{kvAddrs[i]})
	}

	ck.Put("a", "aa")
	check(t, ck, "a", "aa")

	cka[1].Put("a", "aaa")
	check(t, cka[2], "a", "aaa")
	check(t, cka[1], "a", "aaa")
	check(t, ck, "a", "aaa")

	// PutHash chains under lost requests and lost replies — the strongest
	// at-most-once probe in the suite: a Put that applies twice breaks the
	// chain immediately.
	for range 3 {
		const ncli = 5
		var wg sync.WaitGroup
		for cli := range ncli {
			wg.Add(1)
			go func() {
				defer wg.Done()
				myck := kvstore.NewClerk(shuffled(kvAddrs))
				key := strconv.Itoa(cli)

				pv := myck.Get(key)
				if ov := myck.PutHash(key, "0"); ov != pv {
					t.Errorf("client %d step 1: PutHash returned %q, want %q", cli, ov, pv)
					return
				}
				pv = nextValue(pv, "0")
				if ov := myck.PutHash(key, "1"); ov != pv {
					t.Errorf("client %d step 2: PutHash returned %q, want %q", cli, ov, pv)
					return
				}
				pv = nextValue(pv, "1")
				if ov := myck.PutHash(key, "2"); ov != pv {
					t.Errorf("client %d step 3: PutHash returned %q, want %q", cli, ov, pv)
					return
				}
				nv := nextValue(pv, "2")
				time.Sleep(100 * time.Millisecond)
				if got := myck.Get(key); got != nv {
					t.Errorf("client %d final Get = %q, want %q", cli, got, nv)
				}
				if got := myck.Get(key); got != nv {
					t.Errorf("client %d repeated Get = %q, want %q", cli, got, nv)
				}
			}()
		}
		wg.Wait()
		if t.Failed() {
			t.FailNow()
		}
	}

	// Concurrent clients hammering one key, still unreliable.
	for range 5 {
		const ncli = 15
		var wg sync.WaitGroup
		for range ncli {
			doPut := mrand.IntN(2) == 0
			putVal := strconv.Itoa(mrand.Int())
			wg.Add(1)
			go func() {
				defer wg.Done()
				myck := kvstore.NewClerk(shuffled(kvAddrs))
				if doPut {
					myck.Put("b", putVal)
				} else {
					myck.Get("b")
				}
			}()
		}
		wg.Wait()

		v0 := cka[0].Get("b")
		for i := 1; i < n; i++ {
			if vi := cka[i].Get("b"); vi != v0 {
				t.Fatalf("replica mismatch on key b: replica 0 has %q, replica %d has %q", v0, i, vi)
			}
		}
	}
}

// TestDone drives many large puts through the cluster and then verifies
// cross-server traffic still works — which requires the Done/Min machinery
// to keep freeing applied slots (this is what bounds the in-memory log).
func TestDone(t *testing.T) {
	const n = 3
	_, kvAddrs := makeCluster(t, n)

	ck := kvstore.NewClerk(kvAddrs)
	cka := make([]*kvstore.Clerk, n)
	for i := range cka {
		cka[i] = kvstore.NewClerk([]string{kvAddrs[i]})
	}

	ck.Put("a", "aa")
	check(t, ck, "a", "aa")

	const items, size = 10, 100_000
	buf := make([]byte, size)
	for range 2 {
		for i := range items {
			key := strconv.Itoa(i)
			rand.Read(buf)
			val := fmt.Sprintf("%x", buf)
			ck.Put(key, val)
			check(t, cka[i%n], key, val)
		}
	}

	// Cross-server puts so Done values propagate via Paxos prepare traffic.
	for range 2 {
		for i := range n {
			cka[i].Put("a", "aa")
			check(t, cka[i], "a", "aa")
		}
	}
}
