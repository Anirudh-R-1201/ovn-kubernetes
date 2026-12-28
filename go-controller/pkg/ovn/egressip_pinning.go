// SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
// SPDX-License-Identifier: Apache-2.0

package ovn

import (
	"fmt"
	"slices"

	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	corev1 "k8s.io/api/core/v1"
	utilnet "k8s.io/utils/net"

	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/config"
	egressipv1 "github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/crd/egressip/v1"
	libovsdbops "github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/libovsdb/ops"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/nbdb"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/types"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/util"
	"github.com/ovn-kubernetes/ovn-kubernetes/go-controller/pkg/util/rendezvous"
)

// With --egressip-pod-pinning, a pod's reroute policy has one next hop instead
// of all egress nodes. With several next hops, OVS's dp_hash group remaps most
// flows whenever one is added or removed, also flows whose egress node stays
// up, and they get SNATed to another egress IP.
//
// Layer2 networks keep ECMP: their egress node zones also program reroute
// policies for remote pods, which pinning does not cover.
func egressIPPodPinningApplies(ni util.NetInfo) bool {
	return config.OVNKubernetesFeature.EgressIPPodPinning && ni.TopologyType() != types.Layer2Topology
}

// pinnedEgressStatus returns the status of the given IP family the pod is
// pinned to. Statuses are scored by egress IP, not node, so when an egress IP
// fails over to another node, pods pinned to other egress IPs don't move.
func pinnedEgressStatus(podKey string, statuses []egressipv1.EgressIPStatusItem, isV6 bool) (egressipv1.EgressIPStatusItem, bool) {
	var family []egressipv1.EgressIPStatusItem
	var ips []string
	for _, s := range statuses {
		if utilnet.IsIPv6String(s.EgressIP) == isV6 {
			family = append(family, s)
			ips = append(ips, s.EgressIP)
		}
	}
	i := rendezvous.Pick(podKey, ips)
	if i < 0 {
		return egressipv1.EgressIPStatusItem{}, false
	}
	return family[i], true
}

// pinCandidates drops statuses whose egress node this controller hasn't
// loaded yet: no reroute can be programmed towards them.
func (e *EgressIPController) pinCandidates(statuses []egressipv1.EgressIPStatusItem) []egressipv1.EgressIPStatusItem {
	var candidates []egressipv1.EgressIPStatusItem
	for _, s := range statuses {
		if _, loaded := e.getNodeLocality(s.Node); loaded {
			candidates = append(candidates, s)
		}
	}
	return candidates
}

func (e *EgressIPController) remainingPinCandidates(statuses statusMap, removed []egressipv1.EgressIPStatusItem) []egressipv1.EgressIPStatusItem {
	var remaining []egressipv1.EgressIPStatusItem
	for s := range statuses {
		if !slices.Contains(removed, s) {
			remaining = append(remaining, s)
		}
	}
	return e.pinCandidates(remaining)
}

// repinReroutePolicyOps points the pod's reroute policy at target in place of
// the removed status, so the pod's traffic is never left without a reroute.
// It returns false when the pod is pinned elsewhere or target's next hop is
// unknown, and the caller deletes as usual. An empty removedNextHop (node
// gone) repins unconditionally.
func (e *EgressIPController) repinReroutePolicyOps(ni util.NetInfo, ops []ovsdb.Operation, removed, target egressipv1.EgressIPStatusItem,
	egressIPName, removedNextHop, routerName string, pod *corev1.Pod) ([]ovsdb.Operation, bool, error) {
	isEgressIPv6 := utilnet.IsIPv6String(removed.EgressIP)
	dbIDs := getEgressIPLRPReRouteDbIDs(egressIPName, pod.Namespace, pod.Name, getEIPIPFamily(isEgressIPv6), ni.GetNetworkName(), e.controllerName)
	p := libovsdbops.GetPredicate[*nbdb.LogicalRouterPolicy](dbIDs, nil)
	lrps, err := libovsdbops.FindALogicalRouterPoliciesWithPredicate(e.nbClient, routerName, p)
	if err != nil {
		return nil, false, fmt.Errorf("unable to find reroute policies of pod %s/%s on router %s: %w", pod.Namespace, pod.Name, routerName, err)
	}
	var toUpdate []*nbdb.LogicalRouterPolicy
	for _, lrp := range lrps {
		if removedNextHop == "" || slices.Contains(lrp.Nexthops, removedNextHop) {
			toUpdate = append(toUpdate, lrp)
		}
	}
	if len(toUpdate) == 0 {
		return ops, false, nil
	}
	targetNextHop, err := e.attemptToGetNextHopIP(ni, egressIPName, target)
	if err != nil {
		return nil, false, err
	}
	if targetNextHop == "" {
		return ops, false, nil
	}
	for _, lrp := range toUpdate {
		updated := lrp.DeepCopy()
		updated.Nexthops = []string{targetNextHop}
		ops, err = libovsdbops.UpdateLogicalRouterPoliciesOps(e.nbClient, ops, updated)
		if err != nil {
			return nil, false, fmt.Errorf("unable to repin reroute policy %s of pod %s/%s: %w", lrp.UUID, pod.Namespace, pod.Name, err)
		}
	}
	return ops, true, nil
}

// repinPodsBeforeStatusDelete repins the local pods pinned to status before
// deleteEgressIPStatusSetup strips its next hop from every policy, which would
// delete their policies.
func (e *EgressIPController) repinPodsBeforeStatusDelete(name string, status egressipv1.EgressIPStatusItem,
	statusesToRemove []egressipv1.EgressIPStatusItem, podKeys []string) error {
	for _, podKey := range podKeys {
		err := e.podAssignment.DoWithLock(podKey, func(_ string) error {
			podState, exists := e.podAssignment.Load(podKey)
			if !exists || podState.egressIPName != name || !podState.egressStatuses.contains(status) ||
				!egressIPPodPinningApplies(podState.network) {
				return nil
			}
			namespace, podName := getPodNamespaceAndNameFromKey(podKey)
			pod, err := e.watchFactory.GetPod(namespace, podName)
			if err != nil || !e.isPodScheduledOnLocalNode(pod) {
				return nil
			}
			remaining := e.remainingPinCandidates(podState.egressStatuses.statusMap, statusesToRemove)
			target, ok := pinnedEgressStatus(podKey, remaining, utilnet.IsIPv6String(status.EgressIP))
			if !ok {
				return nil
			}
			return e.nodeState.DoWithLock(status.Node, func(_ string) error {
				removedNextHop, err := e.attemptToGetNextHopIP(podState.network, name, status)
				if err != nil {
					return err
				}
				ops, _, err := e.repinReroutePolicyOps(podState.network, nil, status, target, name, removedNextHop,
					podState.network.GetNetworkScopedClusterRouterName(), pod)
				if err != nil {
					return err
				}
				_, err = libovsdbops.TransactAndCheck(e.nbClient, ops)
				return err
			})
		})
		if err != nil {
			return fmt.Errorf("failed to repin pod %s away from EgressIP %s status %v: %w", podKey, name, status, err)
		}
	}
	return nil
}
