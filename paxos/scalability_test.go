package paxos_test

// Scalability characterization runs, skipped with -short. These always pass:
// they log tables for inspection with `go test -v`. Their job is to answer
// "what does adding a peer cost?" in three currencies — RPCs per agreement,
// latency per agreement, and sustained throughput under pipelining.
//
// Note the deliberate split from the correctness tests' waitn: that helper
// backs off from a 10ms sleep, which floors every agreement at ~10ms of
// sleeping and makes measured throughput a property of the poll loop rather
// than of Paxos. Everything here waits at microsecond granularity instead.

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/Ash-Negi/paxos-go/paxos"
)

// clusterSizes are the replica-group sizes characterized below. Odd sizes
// only: an even group tolerates the same number of failures as the odd size
// below it while paying more RPCs per agreement.
var clusterSizes = []int{3, 5, 7, 9, 11, 13}

// pollInterval is fine enough that poll granularity stays well under the
// latencies being measured, but coarse enough that the Status() calls do not
// meaningfully contend with the protocol for the peer lock.
const pollInterval = 50 * time.Microsecond

// awaitDecision blocks until wanted peers have decided seq, polling at
// pollInterval so the caller measures the protocol rather than the poll loop.
func awaitDecision(t *testing.T, pxa []*paxos.Paxos, seq, wanted int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ndecided(t, pxa, seq) >= wanted {
			return
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("timed out waiting for decision: seq=%d ndecided=%d wanted=%d",
		seq, ndecided(t, pxa, seq), wanted)
}

// warmCluster runs a few throwaway instances so that connection setup and
// first-touch allocation land outside the measured window, then returns each
// peer's RPC count so the caller can diff against it.
func warmCluster(t *testing.T, pxa []*paxos.Paxos, warmup int) []int {
	t.Helper()
	for i := range warmup {
		pxa[0].Start(i, fmt.Sprintf("w%d", i))
		awaitDecision(t, pxa, i, len(pxa))
	}
	before := make([]int, len(pxa))
	for i := range pxa {
		before[i] = pxa[i].RPCCount()
	}
	return before
}

// rpcsSince totals RPCs issued across the cluster since the before snapshot.
func rpcsSince(pxa []*paxos.Paxos, before []int) int {
	total := 0
	for i := range pxa {
		total += pxa[i].RPCCount() - before[i]
	}
	return total
}

// percentile returns the p'th percentile of d using nearest-rank. d is sorted
// in place.
func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	rank := int(p / 100 * float64(len(d)))
	if rank >= len(d) {
		rank = len(d) - 1
	}
	return d[rank]
}

func mean(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	var sum time.Duration
	for _, v := range d {
		sum += v
	}
	return sum / time.Duration(len(d))
}

// TestScalabilityRPCCost measures the communication overhead of one agreement
// as the group grows: a single proposer, one instance at a time, no
// contention. This is the best case, and it should sit exactly on the 3*(N-1)
// floor — Prepare, Accept, and Decide to each of the other N-1 peers.
func TestScalabilityRPCCost(t *testing.T) {
	if testing.Short() {
		t.Skip("characterization run; skipped with -short")
	}
	const ninst, warmup = 50, 5

	t.Log("Communication overhead vs replica-group size (uncontended)")
	t.Logf("%-4s  %-14s  %-14s  %-14s  %-10s  %s",
		"N", "RPCs/agree", "floor 3(N-1)", "mean latency", "p99", "agree/sec")

	for _, n := range clusterSizes {
		pxa := makeCluster(t, n)
		before := warmCluster(t, pxa, warmup)

		latencies := make([]time.Duration, 0, ninst)
		start := time.Now()
		for i := range ninst {
			seq := warmup + i
			at := time.Now()
			pxa[0].Start(seq, fmt.Sprintf("v%d", seq))
			awaitDecision(t, pxa, seq, n)
			latencies = append(latencies, time.Since(at))
		}
		elapsed := time.Since(start)

		floor := 3 * (n - 1)
		t.Logf("%-4d  %-14.1f  %-14d  %-14s  %-10s  %.0f",
			n,
			float64(rpcsSince(pxa, before))/ninst,
			floor,
			mean(latencies).Round(time.Microsecond),
			percentile(latencies, 99).Round(time.Microsecond),
			float64(ninst)/elapsed.Seconds())
		cleanup(pxa)
	}
}

// TestScalabilityPipelined measures sustained throughput with many instances
// in flight at once. The serial run above is latency-bound — it can never
// exceed 1/latency — so it understates what the group can actually absorb.
// Paxos instances are independent, so a real client pipelines them.
func TestScalabilityPipelined(t *testing.T) {
	if testing.Short() {
		t.Skip("characterization run; skipped with -short")
	}
	const ninst, warmup, reps = 200, 5, 5

	t.Log("Sustained throughput with instances pipelined (uncontended)")
	t.Logf("median of %d reps, %d instances each", reps, ninst)
	t.Logf("%-4s  %-12s  %-16s  %-14s  %s",
		"N", "time(ms)", "agreements/sec", "RPCs/agree", "RPCs/sec")

	for _, n := range clusterSizes {
		rates := make([]float64, 0, reps)
		var lastElapsed time.Duration
		var lastPerAgreement float64

		for range reps {
			pxa := makeCluster(t, n)
			before := warmCluster(t, pxa, warmup)

			start := time.Now()
			for i := range ninst {
				pxa[0].Start(warmup+i, fmt.Sprintf("v%d", warmup+i))
			}
			// Wait in sequence order from a single goroutine. One waiter per
			// instance would put 200 pollers on every peer's lock, and that
			// self-inflicted contention swamps the protocol it is timing.
			// Instances are all in flight already, so waiting in order costs
			// nothing: the loop finishes when the slowest one lands.
			for i := range ninst {
				awaitDecision(t, pxa, warmup+i, n)
			}
			lastElapsed = time.Since(start)

			rates = append(rates, float64(ninst)/lastElapsed.Seconds())
			lastPerAgreement = float64(rpcsSince(pxa, before)) / ninst
			cleanup(pxa)
		}

		sort.Float64s(rates)
		median := rates[len(rates)/2]
		t.Logf("%-4d  %-12d  %-16.0f  %-14.1f  %.0f",
			n, lastElapsed.Milliseconds(), median, lastPerAgreement,
			median*lastPerAgreement)
	}
}

// TestScalabilityUnderContention is the adversarial variant: every peer
// proposes a different value for the same slot, so proposers preempt each
// other and retry with higher proposal numbers. RPCs per agreement climbs
// past the 3*(N-1) floor with every collision, and the gap is the real cost
// of a large group.
func TestScalabilityUnderContention(t *testing.T) {
	if testing.Short() {
		t.Skip("characterization run; skipped with -short")
	}
	const ninst, warmup = 30, 3

	t.Log("Contention: all N peers propose a different value for every slot")
	t.Logf("%-4s  %-14s  %-12s  %-16s  %-14s  %s",
		"N", "RPCs/agree", "floor", "overhead vs floor", "mean latency", "agree/sec")

	for _, n := range clusterSizes {
		pxa := makeCluster(t, n)
		before := warmCluster(t, pxa, warmup)

		latencies := make([]time.Duration, 0, ninst)
		start := time.Now()
		for round := range ninst {
			seq := warmup + round
			at := time.Now()
			for i := range n {
				pxa[i].Start(seq, n*seq+i)
			}
			awaitDecision(t, pxa, seq, n)
			latencies = append(latencies, time.Since(at))
		}
		elapsed := time.Since(start)

		floor := 3 * (n - 1)
		perAgreement := float64(rpcsSince(pxa, before)) / ninst
		t.Logf("%-4d  %-14.1f  %-12d  %-16s  %-14s  %.0f",
			n, perAgreement, floor,
			fmt.Sprintf("%.2fx", perAgreement/float64(floor)),
			mean(latencies).Round(time.Microsecond),
			float64(ninst)/elapsed.Seconds())
		cleanup(pxa)
	}
}
