// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

// Package rendezvous implements rendezvous (highest random weight) hashing:
// a key goes to the candidate with the highest hash(key, candidate). Removing
// a candidate moves only its keys; adding one moves only the keys it wins.
package rendezvous

import "hash/fnv"

// Pick returns the index of the candidate with the highest score for key,
// or -1 if there are no candidates. Scores must not depend on the process, so
// every ovnkube instance makes the same choice.
func Pick(key string, candidates []string) int {
	best := -1
	var bestScore uint64
	for i, c := range candidates {
		h := fnv.New64a()
		_, _ = h.Write([]byte(key))
		_, _ = h.Write([]byte(c))
		if s := mix64(h.Sum64()); best == -1 || s > bestScore {
			best, bestScore = i, s
		}
	}
	return best
}

// mix64 is the splitmix64 finalizer. Without it, FNV-1a barely changes the
// high bits for candidates that differ only in their last bytes, which skews
// the comparison.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
