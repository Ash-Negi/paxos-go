package paxos_test

// Adapted from the MIT 6.824 paxos test suite, rewritten for this package's
// TCP transport. Each test allocates fresh ports so tests can run in
// parallel or be re-run without "address already in use" errors.

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/Ash-Negi/paxos-go/paxos"
)

// freeAddrs allocates n free TCP ports by opening then closing listeners.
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

func makeCluster(t *testing.T, n int) []*paxos.Paxos {
	t.Helper()
	return clusterOn(t, freeAddrs(t, n))
}

func clusterOn(t *testing.T, addrs []string) []*paxos.Paxos {
	t.Helper()
	pxa := make([]*paxos.Paxos, len(addrs))
	t.Cleanup(func() { cleanup(pxa) })
	for i := range pxa {
		px, err := paxos.New(addrs, i)
		if err != nil {
			t.Fatalf("starting peer %d: %v", i, err)
		}
		pxa[i] = px
	}
	return pxa
}

func cleanup(pxa []*paxos.Paxos) {
	for _, px := range pxa {
		if px != nil {
			px.Kill()
		}
	}
}

// ndecided counts how many peers have decided seq, failing the test if two
// peers decided different values — the agreement property.
func ndecided(t *testing.T, pxa []*paxos.Paxos, seq int) int {
	t.Helper()
	count := 0
	var value any
	for _, px := range pxa {
		if px == nil {
			continue
		}
		decided, v := px.Status(seq)
		if !decided {
			continue
		}
		if count > 0 && v != value {
			t.Fatalf("decided values do not match: seq=%d %v != %v", seq, value, v)
		}
		count++
		value = v
	}
	return count
}

func waitn(t *testing.T, pxa []*paxos.Paxos, seq, wanted int) {
	t.Helper()
	sleep := 10 * time.Millisecond
	for range 30 {
		if ndecided(t, pxa, seq) >= wanted {
			return
		}
		time.Sleep(sleep)
		if sleep < time.Second {
			sleep *= 2
		}
	}
	if nd := ndecided(t, pxa, seq); nd < wanted {
		t.Fatalf("too few decided: seq=%d ndecided=%d wanted=%d", seq, nd, wanted)
	}
}

func waitMajority(t *testing.T, pxa []*paxos.Paxos, seq int) {
	t.Helper()
	waitn(t, pxa, seq, len(pxa)/2+1)
}

// ---- tests ----------------------------------------------------------------

func TestBasic(t *testing.T) {
	const n = 3
	pxa := makeCluster(t, n)

	// Single proposer.
	pxa[0].Start(0, "hello")
	waitn(t, pxa, 0, n)

	// Many proposers, same value.
	for i := range n {
		pxa[i].Start(1, 77)
	}
	waitn(t, pxa, 1, n)

	// Many proposers, different values.
	pxa[0].Start(2, 100)
	pxa[1].Start(2, 101)
	pxa[2].Start(2, 102)
	waitn(t, pxa, 2, n)

	// Out-of-order instances.
	pxa[0].Start(7, 700)
	pxa[0].Start(6, 600)
	pxa[1].Start(5, 500)
	waitn(t, pxa, 7, n)
	pxa[0].Start(4, 400)
	pxa[1].Start(3, 300)
	waitn(t, pxa, 6, n)
	waitn(t, pxa, 5, n)
	waitn(t, pxa, 4, n)
	waitn(t, pxa, 3, n)

	if got := pxa[0].Max(); got != 7 {
		t.Fatalf("Max() = %d, want 7", got)
	}
}

func TestDeaf(t *testing.T) {
	const n = 5
	pxa := makeCluster(t, n)

	pxa[0].Start(0, "hello")
	waitn(t, pxa, 0, n)

	// Peers 0 and 4 go deaf: they ignore inbound RPCs but can still send.
	pxa[0].SetDeaf(true)
	pxa[n-1].SetDeaf(true)

	pxa[1].Start(1, "goodbye")
	waitMajority(t, pxa, 1)
	time.Sleep(time.Second)
	if nd := ndecided(t, pxa, 1); nd != n-2 {
		t.Fatalf("a deaf peer heard about a decision: ndecided=%d want %d", nd, n-2)
	}

	// A deaf peer proposing for itself still learns the decided value.
	pxa[0].Start(1, "xxx")
	waitn(t, pxa, 1, n-1)
	time.Sleep(time.Second)
	if nd := ndecided(t, pxa, 1); nd != n-1 {
		t.Fatalf("a deaf peer heard about a decision: ndecided=%d want %d", nd, n-1)
	}

	pxa[n-1].Start(1, "yyy")
	waitn(t, pxa, 1, n)
}

func TestForget(t *testing.T) {
	const n = 6
	pxa := makeCluster(t, n)

	for i := range n {
		if m := pxa[i].Min(); m > 0 {
			t.Fatalf("wrong initial Min() %d", m)
		}
	}

	pxa[0].Start(0, "00")
	pxa[1].Start(1, "11")
	pxa[2].Start(2, "22")
	pxa[0].Start(6, "66")
	pxa[1].Start(7, "77")
	waitn(t, pxa, 0, n)

	// Nobody has called Done, so Min must stay 0.
	for i := range n {
		if m := pxa[i].Min(); m != 0 {
			t.Fatalf("Min() = %d before any Done, want 0", m)
		}
	}
	waitn(t, pxa, 1, n)
	for i := range n {
		if m := pxa[i].Min(); m != 0 {
			t.Fatalf("Min() = %d before any Done, want 0", m)
		}
	}

	// Everyone finishes 0; everyone but peer 0 finishes 1. Min should
	// converge to 1 once Done values have gossiped around.
	for i := range n {
		pxa[i].Done(0)
	}
	for i := 1; i < n; i++ {
		pxa[i].Done(1)
	}
	for i := range n {
		pxa[i].Start(8+i, "xx")
	}

	for range 12 {
		allAt1 := true
		for i := range n {
			if pxa[i].Min() != 1 {
				allAt1 = false
				break
			}
		}
		if allAt1 {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("Min() did not advance after Done()")
}

func TestMany(t *testing.T) {
	runMany(t, 3, 30)
}

// The same contention pattern at larger cluster sizes: more proposers racing
// per slot exercises the backoff and proposal-number generation harder.
func TestManyPeers(t *testing.T) {
	for _, n := range []int{11, 13} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) { runMany(t, n, 30) })
	}
}

func runMany(t *testing.T, n, ninst int) {
	pxa := makeCluster(t, n)

	for i := range n {
		pxa[i].Start(0, 0)
	}
	for seq := 1; seq < ninst; seq++ {
		// Bound how far the cluster runs ahead, to limit goroutine pile-up.
		for seq >= 5 && ndecided(t, pxa, seq-5) < n {
			time.Sleep(20 * time.Millisecond)
		}
		for i := range n {
			pxa[i].Start(seq, seq*10+i)
		}
	}
	for seq := 1; seq < ninst; seq++ {
		waitn(t, pxa, seq, n)
	}
}

// A late-joining peer must learn values decided before it existed.
func TestOld(t *testing.T) {
	const n = 5
	addrs := freeAddrs(t, n)
	pxa := make([]*paxos.Paxos, n)
	t.Cleanup(func() { cleanup(pxa) })

	newPeer := func(i int) *paxos.Paxos {
		px, err := paxos.New(addrs, i)
		if err != nil {
			t.Fatalf("starting peer %d: %v", i, err)
		}
		return px
	}

	// Bring up only peers 1, 2, 3.
	pxa[1] = newPeer(1)
	pxa[2] = newPeer(2)
	pxa[3] = newPeer(3)
	pxa[1].Start(1, 111)
	waitMajority(t, pxa, 1)

	// Peer 0 joins late and proposes a conflicting value; it must end up
	// with the already-decided 111.
	pxa[0] = newPeer(0)
	pxa[0].Start(1, 222)
	waitn(t, pxa, 1, 4)
}

func TestManyUnreliable(t *testing.T) {
	const n, ninst = 3, 20
	pxa := makeCluster(t, n)

	for i := range n {
		pxa[i].SetUnreliable(true)
		pxa[i].Start(0, 0)
	}
	for seq := 1; seq < ninst; seq++ {
		for seq >= 3 && ndecided(t, pxa, seq-3) < n {
			time.Sleep(20 * time.Millisecond)
		}
		for i := range n {
			pxa[i].Start(seq, seq*10+i)
		}
	}
	for seq := 1; seq < ninst; seq++ {
		waitn(t, pxa, seq, n)
	}
}

// With a single proposer and serial agreements, total RPC traffic must stay
// within a small constant factor of the 3*(N-1) protocol floor
// (N-1 Prepares + N-1 Accepts + N-1 Decides; self-calls skip the network).
func TestRPCCount(t *testing.T) {
	const n, ninst = 3, 5
	pxa := makeCluster(t, n)

	for seq := range ninst {
		pxa[0].Start(seq, "x")
		waitn(t, pxa, seq, n)
	}
	time.Sleep(500 * time.Millisecond)

	total := 0
	for _, px := range pxa {
		total += px.RPCCount()
	}
	expected := ninst * n * n
	if total > expected {
		t.Fatalf("too many RPCs for serial starts: got %d, want <= %d", total, expected)
	}
}

// ---- characterization runs (skipped with -short) ---------------------------

// Measures throughput and RPC cost as the cluster grows, single proposer, no
// contention. Always passes: it logs a table for inspection with `go test -v`.
func TestScalabilityByClusterSize(t *testing.T) {
	if testing.Short() {
		t.Skip("characterization run; skipped with -short")
	}
	const ninst, warmup = 20, 5

	t.Log("Paxos scalability: RPC cost vs cluster size")
	t.Logf("%-4s  %-10s  %-16s  %-16s  %s",
		"N", "time(ms)", "agreements/sec", "RPCs/agreement", "theoretical min RPCs")

	for _, n := range []int{3, 5, 7, 9, 11, 13} {
		pxa := makeCluster(t, n)

		for i := range warmup {
			pxa[0].Start(i, fmt.Sprintf("w%d", i))
			waitn(t, pxa, i, n)
		}
		before := make([]int, n)
		for i := range n {
			before[i] = pxa[i].RPCCount()
		}

		start := time.Now()
		for i := range ninst {
			seq := warmup + i
			pxa[0].Start(seq, fmt.Sprintf("v%d", seq))
			waitn(t, pxa, seq, n)
		}
		elapsed := time.Since(start)

		total := 0
		for i := range n {
			total += pxa[i].RPCCount() - before[i]
		}
		t.Logf("%-4d  %-10d  %-16.1f  %-16.1f  %d",
			n, elapsed.Milliseconds(),
			float64(ninst)/elapsed.Seconds(),
			float64(total)/ninst,
			3*(n-1))
		cleanup(pxa)
	}
}

// The contention variant: all N peers propose different values for every
// slot, forcing retries. RPCs/agreement grows past the 3*(N-1) floor with
// every collision.
func TestScalabilityUnderContention(t *testing.T) {
	if testing.Short() {
		t.Skip("characterization run; skipped with -short")
	}
	const ninst, warmup = 10, 3

	t.Log("Paxos scalability under contention (all N peers propose per slot)")
	t.Logf("%-4s  %-10s  %-16s  %-16s  %s",
		"N", "time(ms)", "agreements/sec", "RPCs/agreement", "overhead vs floor")

	for _, n := range []int{3, 5, 7, 9, 11, 13} {
		pxa := makeCluster(t, n)

		for i := range warmup {
			pxa[0].Start(i, fmt.Sprintf("w%d", i))
			waitn(t, pxa, i, n)
		}
		before := make([]int, n)
		for i := range n {
			before[i] = pxa[i].RPCCount()
		}

		start := time.Now()
		for round := range ninst {
			seq := warmup + round
			for i := range n {
				pxa[i].Start(seq, n*seq+i)
			}
			waitn(t, pxa, seq, n)
		}
		elapsed := time.Since(start)

		total := 0
		for i := range n {
			total += pxa[i].RPCCount() - before[i]
		}
		floor := 3 * (n - 1)
		perAgreement := float64(total) / ninst
		t.Logf("%-4d  %-10d  %-16.1f  %-16.1f  %.2fx (floor=%d)",
			n, elapsed.Milliseconds(),
			float64(ninst)/elapsed.Seconds(),
			perAgreement,
			perAgreement/float64(floor), floor)
		cleanup(pxa)
	}
}
