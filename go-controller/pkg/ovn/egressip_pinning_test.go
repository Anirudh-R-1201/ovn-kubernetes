// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package ovn

import (
	"testing"

	egressipv1 "github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/crd/egressip/v1"
)

func TestPinnedEgressStatus(t *testing.T) {
	v4a := egressipv1.EgressIPStatusItem{Node: "node1", EgressIP: "192.168.126.101"}
	v4b := egressipv1.EgressIPStatusItem{Node: "node2", EgressIP: "192.168.126.102"}
	v6 := egressipv1.EgressIPStatusItem{Node: "node3", EgressIP: "fc00::101"}

	if got, ok := pinnedEgressStatus("ns_pod", []egressipv1.EgressIPStatusItem{v4a, v6, v4b}, true); !ok || got != v6 {
		t.Fatalf("IPv6 pick = %v, %v; want %v", got, ok, v6)
	}
	if _, ok := pinnedEgressStatus("ns_pod", []egressipv1.EgressIPStatusItem{v6}, false); ok {
		t.Fatal("picked an IPv6 status for the IPv4 policy")
	}

	// When the winning egress IP fails over to another node, the pod follows it.
	got, _ := pinnedEgressStatus("ns_pod", []egressipv1.EgressIPStatusItem{v4a, v4b}, false)
	other := v4a
	if got == v4a {
		other = v4b
	}
	moved := egressipv1.EgressIPStatusItem{Node: "node9", EgressIP: got.EgressIP}
	if again, _ := pinnedEgressStatus("ns_pod", []egressipv1.EgressIPStatusItem{other, moved}, false); again != moved {
		t.Fatalf("after %s moved to node9 the pod is pinned to %v, want %v", got.EgressIP, again, moved)
	}
}
