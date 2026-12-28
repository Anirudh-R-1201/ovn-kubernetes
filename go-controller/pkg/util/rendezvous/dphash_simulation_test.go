// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package rendezvous

import (
	"math/rand"
	"slices"
	"testing"
)

// The simulation below compares, for one egress node added or removed, the
// OVS dp_hash group that ECMP reroutes use today with pinning each pod to one
// egress node with Pick.

// webster returns the slot → bucket table OVS builds for n buckets of equal
// weight. It follows group_setup_dp_hash_table step by step.
func webster(n int) []int {
	minSlots := n // total weight / minimum weight
	minSlots2 := max(minSlots, min(n*4, 256))
	nHash := 1
	for nHash < minSlots2 {
		nHash <<= 1
	}
	nHash = max(16, nHash)

	divisor := make([]int, n)
	value := make([]float64, n)
	for i := range n {
		divisor[i] = 1
		value[i] = 1
	}
	table := make([]int, nHash)
	for slot := range table {
		winner := 0
		for i := 1; i < n; i++ {
			if value[i] > value[winner] {
				winner = i
			}
		}
		divisor[winner] += 2
		value[winner] = 1 / float64(divisor[winner])
		table[slot] = winner
	}
	return table
}

type flow struct {
	pod  string
	hash uint32
}

type churn struct {
	survivorMoved float64 // share of flows on a node that stays up that move to another node
	totalMoved    float64 // share of all flows that change node
	podsRewritten int     // reroute policies ovnkube rewrites in NB
}

// ecmpNode returns the egress node a flow uses with a dp_hash group over
// nodes. Buckets follow the order of the policy's nexthops, which northd reads
// from an OVSDB set and so are sorted.
func ecmpNode(f flow, sortedNodes []string, table []int) string {
	return sortedNodes[table[int(f.hash)&(len(table)-1)]]
}

func hrwNode(f flow, nodes []string) string {
	return nodes[Pick(f.pod, nodes)]
}

func measure(flows []flow, before, after []string, place func(flow, []string) string, podChanged func(string) bool) churn {
	var survivors, survivorMoved, moved int
	for _, f := range flows {
		b, a := place(f, before), place(f, after)
		if b != a {
			moved++
		}
		if slices.Contains(after, b) {
			survivors++
			if b != a {
				survivorMoved++
			}
		}
	}
	pods := map[string]bool{}
	for _, f := range flows {
		if podChanged(f.pod) {
			pods[f.pod] = true
		}
	}
	return churn{
		survivorMoved: float64(survivorMoved) / float64(max(survivors, 1)),
		totalMoved:    float64(moved) / float64(len(flows)),
		podsRewritten: len(pods),
	}
}

func makeFlows(pods, flowsPerPod int, rng *rand.Rand) []flow {
	flows := make([]flow, 0, pods*flowsPerPod)
	for _, p := range podKeys(pods) {
		for range flowsPerPod {
			flows = append(flows, flow{pod: p, hash: rng.Uint32()})
		}
	}
	return flows
}

// simulate removes each egress node in turn (or adds one) and averages the
// churn for both placements.
func simulate(flows []flow, n int, remove bool) (ecmp, hrw churn) {
	all := nodeNames(n + 1)
	type event struct{ before, after []string }
	var events []event
	if remove {
		for k := range n {
			after := slices.Delete(slices.Clone(all[:n]), k, k+1)
			events = append(events, event{all[:n], after})
		}
	} else {
		events = append(events, event{all[:n], all})
	}

	ecmpTables := map[int][]int{}
	ecmpPlace := func(f flow, nodes []string) string {
		t, ok := ecmpTables[len(nodes)]
		if !ok {
			t = webster(len(nodes))
			ecmpTables[len(nodes)] = t
		}
		return ecmpNode(f, slices.Sorted(slices.Values(nodes)), t)
	}
	for _, ev := range events {
		e := measure(flows, ev.before, ev.after, ecmpPlace, func(string) bool { return true })
		h := measure(flows, ev.before, ev.after, hrwNode, func(pod string) bool {
			return ev.before[Pick(pod, ev.before)] != ev.after[Pick(pod, ev.after)]
		})
		ecmp.survivorMoved += e.survivorMoved / float64(len(events))
		ecmp.totalMoved += e.totalMoved / float64(len(events))
		ecmp.podsRewritten += e.podsRewritten / len(events)
		hrw.survivorMoved += h.survivorMoved / float64(len(events))
		hrw.totalMoved += h.totalMoved / float64(len(events))
		hrw.podsRewritten += h.podsRewritten / len(events)
	}
	return ecmp, hrw
}

// TestEgressNodeChurnSimulation prints the table quoted in the commit message:
// go test -run EgressNodeChurn -v.
func TestEgressNodeChurnSimulation(t *testing.T) {
	const pods, flowsPerPod = 2000, 20
	flows := makeFlows(pods, flowsPerPod, rand.New(rand.NewSource(1)))
	t.Logf("%d pods x %d flows; averaged over every removed node", pods, flowsPerPod)
	t.Logf("%-7s %-3s | %-28s | %-28s | %s", "event", "n", "ECMP survivors moved / all", "HRW survivors moved / all", "LRPs ECMP / HRW")
	for _, remove := range []bool{true, false} {
		for n := 2; n <= 8; n++ {
			ecmp, hrw := simulate(flows, n, remove)
			ev := "add"
			if remove {
				ev = "remove"
			}
			t.Logf("%-7s %-3d | %12.1f%% / %8.1f%%     | %12.1f%% / %8.1f%%     | %6d / %6d",
				ev, n, 100*ecmp.survivorMoved, 100*ecmp.totalMoved, 100*hrw.survivorMoved, 100*hrw.totalMoved,
				ecmp.podsRewritten, hrw.podsRewritten)
		}
	}
}
