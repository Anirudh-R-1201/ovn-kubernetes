// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package rendezvous

import (
	"fmt"
	"testing"
)

func nodeNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("node-%d", i)
	}
	return names
}

func podKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("10.128.%d.%d", i/250, i%250+2)
	}
	return keys
}

// Removing a candidate moves only the keys that were on it; adding one moves
// keys only onto the new candidate.
func TestPickMinimalDisruption(t *testing.T) {
	keys := podKeys(5000)
	for n := 2; n <= 8; n++ {
		nodes := nodeNames(n + 1)
		before, after := nodes[:n], nodes
		moved := 0
		for _, k := range keys {
			b, a := before[Pick(k, before)], after[Pick(k, after)]
			if b != a {
				if a != nodes[n] {
					t.Fatalf("n=%d: key %s moved from %s to %s, not to the added node", n, k, b, a)
				}
				moved++
			}
		}
		want := float64(len(keys)) / float64(n+1)
		if got := float64(moved); got < 0.8*want || got > 1.2*want {
			t.Errorf("n=%d: %d keys moved to the added node, want about %.0f", n, moved, want)
		}
	}
}

func TestPickBalance(t *testing.T) {
	keys := podKeys(10000)
	nodes := nodeNames(4)
	counts := make([]int, len(nodes))
	for _, k := range keys {
		counts[Pick(k, nodes)]++
	}
	mean := len(keys) / len(nodes)
	for i, c := range counts {
		if c < mean*9/10 || c > mean*11/10 {
			t.Errorf("node %s got %d keys, want within 10%% of %d: %v", nodes[i], c, mean, counts)
		}
	}
}

func BenchmarkPick(b *testing.B) {
	for _, n := range []int{2, 4, 8, 16} {
		nodes := nodeNames(n)
		b.Run(fmt.Sprintf("candidates=%d", n), func(b *testing.B) {
			for b.Loop() {
				Pick("10.128.3.17", nodes)
			}
		})
	}
}
