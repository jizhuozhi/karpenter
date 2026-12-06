/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduling

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"github.com/samber/lo"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling/dynamicresources"
	"sigs.k8s.io/karpenter/pkg/scheduling/simulation"
	"sigs.k8s.io/karpenter/pkg/utils/resources"
)

type simulationEvaluator interface {
	HasScheduler(string) bool
	AllowsFallback(string) bool
	Evaluate(context.Context, simulation.Request) ([]simulation.Result, error)
	CloseIdleConnections()
}

// externalSimulation is private to a single Solve. Candidate evaluation only reads
// its state in parallel. The winning placement is recorded after Add succeeds.
type externalSimulation struct {
	client         simulationEvaluator
	originalPods   map[client.ObjectKey]*corev1.Pod
	base           simulation.Request
	placements     []simulation.Placement
	endpointErrors sync.Map
}

// WithExternalSimulation enables external checks for the specified evaluator and preserves original Pods.
func WithExternalSimulation(c simulationEvaluator, pods []*corev1.Pod) Options {
	return func(opts *options) {
		opts.externalSimulation = &externalSimulation{
			client: c,
			originalPods: lo.SliceToMap(pods, func(p *corev1.Pod) (client.ObjectKey, *corev1.Pod) {
				return client.ObjectKeyFromObject(p), simulationPod(p)
			}),
		}
	}
}

// simulationPod preserves the original pod constraints but removes its previous
// binding. A disruption simulation explicitly removes the original by UID.
func simulationPod(p *corev1.Pod) *corev1.Pod {
	copy := p.DeepCopy()
	copy.Spec.NodeName = ""
	copy.Status.NominatedNodeName = ""
	return copy
}

func externalNodeName(n *state.StateNode) string {
	if n.Node != nil {
		return n.Node.Name
	}
	return n.Name()
}

func (s *Scheduler) initializeExternalSimulation(stateNodes []*state.StateNode) {
	external := s.externalSimulation
	external.base.SimulationID = string(s.uuid)
	external.base.ExistingNodeNames = []string{}
	known := sets.New[string]()
	for _, n := range stateNodes {
		if n.Node != nil {
			known.Insert(n.Node.Name)
		}
	}
	external.base.ExistingNodeNames = sets.List(known)
	for n := range s.cluster.Nodes() {
		if n.Node != nil && !known.Has(n.Node.Name) {
			external.base.RemovedNodeNames = append(external.base.RemovedNodeNames, n.Node.Name)
		}
	}
	sort.Strings(external.base.RemovedNodeNames)
	external.base.RemovedPodUIDs = sets.List(s.deletingPodUIDs)
	for _, n := range s.existingNodes {
		if n.Node != nil && n.Initialized() {
			continue
		}
		// Nodes still registering or initializing are modeled as future capacity.
		// Preserve their actual names when registered so the service can overlay
		// the hypothetical Node without losing any pods already bound to it.
		name := externalNodeName(n.StateNode)
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if n.Node != nil {
			node = n.Node.DeepCopy()
		}
		node.Labels = lo.Assign(n.Labels(), map[string]string{corev1.LabelHostname: n.HostName()})
		node.Spec.Taints = n.cachedTaints
		node.Spec.Unschedulable = false
		node.Status.Capacity = n.Capacity()
		node.Status.Allocatable = n.Allocatable()
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		var nodeClassRef *v1.NodeClassReference
		if n.NodeClaim != nil {
			nodeClassRef = n.NodeClaim.Spec.NodeClassRef
		}
		external.base.VirtualNodes = append(external.base.VirtualNodes, simulation.VirtualNode{
			Name: name,
			Variants: []simulation.NodeVariant{{
				Node:            *node,
				NodeClassRef:    nodeClassRef,
				DaemonResources: resources.Subtract(n.cachedAvailable, n.remainingResources),
			}},
		})
	}
}

func (s *Scheduler) externalPlacement(p *corev1.Pod, nodeName string) simulation.Placement {
	original := s.externalSimulation.originalPods[client.ObjectKeyFromObject(p)]
	if original == nil {
		original = simulationPod(p)
	}
	return simulation.Placement{Pod: original, NodeName: nodeName}
}

func (s *Scheduler) recordExternalPlacement(p *corev1.Pod, nodeName string) {
	if s.externalSimulation != nil {
		s.externalSimulation.placements = append(s.externalSimulation.placements, s.externalPlacement(p, nodeName))
	}
}

// externalRequest builds a complete proposal including placements made by all
// profiles. A later placement can invalidate an earlier custom scheduling check.
func (s *Scheduler) externalRequest(p *corev1.Pod, nodeName string) (simulation.Request, []string) {
	external := s.externalSimulation
	request := external.base
	request.Placements = append(append([]simulation.Placement{}, external.placements...), s.externalPlacement(p, nodeName))
	profiles := sets.New[string]()
	for _, placement := range request.Placements {
		name := simulation.DefaultSchedulerName(placement.Pod.Spec.SchedulerName)
		if external.client.HasScheduler(name) {
			profiles.Insert(name)
		}
	}
	if len(profiles) == 0 {
		return request, nil
	}
	request.VirtualNodes = append([]simulation.VirtualNode{}, request.VirtualNodes...)
	for _, n := range s.newNodeClaims {
		if n.hostname == nodeName {
			continue
		}
		request.VirtualNodes = append(request.VirtualNodes, virtualNode(n, n.Requirements, n.InstanceTypeOptions))
	}
	return request, sets.List(profiles)
}

// evaluateExternal intersects the alternatives approved by every relevant
// scheduler. FailurePolicy=Ignore permits transport errors and Unknown results,
// but an explicit Unschedulable result always excludes the alternative.
func (s *Scheduler) evaluateExternal(ctx context.Context, req simulation.Request, profiles []string) (sets.Set[string], error) {
	accepted := sets.New(lo.Map(req.Alternatives, func(a simulation.Alternative, _ int) string { return a.ID })...)
	var rejection error
	for _, profile := range profiles {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		req.SchedulerName = profile
		req.Alternatives = lo.Filter(req.Alternatives, func(a simulation.Alternative, _ int) bool { return accepted.Has(a.ID) })
		if len(req.Alternatives) == 0 {
			break
		}
		var results []simulation.Result
		var err error
		if cachedError, exists := s.externalSimulation.endpointErrors.Load(profile); exists {
			err = cachedError.(error)
		} else {
			results, err = s.externalSimulation.client.Evaluate(ctx, req)
			if err != nil && ctx.Err() == nil {
				s.externalSimulation.endpointErrors.Store(profile, err)
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		fallback := s.externalSimulation.client.AllowsFallback(profile)
		if err != nil {
			if fallback {
				log.FromContext(ctx).V(1).Info("using built-in scheduling simulation after external scheduler error", "SchedulerSimulationConfiguration", klog.KRef("", profile), "error", err)
				continue
			}
			return nil, fmt.Errorf("external scheduler %q simulation failed, %w", profile, err)
		}
		for _, result := range results {
			if result.Status == simulation.StatusSchedulable || (result.Status == simulation.StatusUnknown && fallback) {
				continue
			}
			accepted.Delete(result.ID)
			rejection = fmt.Errorf("external scheduler %q returned %s, %s", profile, result.Status, result.Message)
		}
	}
	if len(accepted) == 0 {
		return accepted, rejection
	}
	return accepted, nil
}

func (s *Scheduler) requiresExternalCheck(p *corev1.Pod) bool {
	if s.externalSimulation == nil {
		return false
	}
	external := s.externalSimulation
	if external.client.HasScheduler(p.Spec.SchedulerName) {
		return true
	}
	return lo.ContainsBy(external.placements, func(placement simulation.Placement) bool {
		return external.client.HasScheduler(placement.Pod.Spec.SchedulerName)
	})
}

// addToExistingNodeWithExternalSimulation evaluates the built-in feasible
// existing-node destinations in bounded batches. The external scheduler sees
// each destination against the same set of assumed placements.
func (s *Scheduler) addToExistingNodeWithExternalSimulation(ctx context.Context, p *corev1.Pod, volumes scheduling.Volumes) error {
	type candidate struct {
		node         *ExistingNode
		requirements scheduling.Requirements
		allocation   *dynamicresources.AllocationResult
	}
	const batchSize = 32
	var lastErr error
	for start := 0; start < len(s.existingNodes); start += batchSize {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nodes := s.existingNodes[start:min(start+batchSize, len(s.existingNodes))]
		candidates := make([]candidate, len(nodes))
		parallelizeUntil(s.numConcurrentReconciles, len(nodes), func(i int) bool {
			n := nodes[i]
			if !s.canPlaceOnExistingNode(n, p) {
				return true
			}
			reqs, allocation, err := n.CanAdd(ctx, p, s.cachedPodData[p.UID], volumes, s.allocator)
			if err == nil {
				candidates[i] = candidate{node: n, requirements: reqs, allocation: allocation}
			}
			return true
		})
		var alternatives []simulation.Alternative
		for _, c := range candidates {
			if c.node != nil {
				name := externalNodeName(c.node.StateNode)
				alternatives = append(alternatives, simulation.Alternative{ID: name, TargetNodeName: name})
			}
		}
		if len(alternatives) == 0 {
			continue
		}
		request, profiles := s.externalRequest(p, alternatives[0].TargetNodeName)
		request.Alternatives = alternatives
		accepted, err := s.evaluateExternal(ctx, request, profiles)
		if err != nil {
			lastErr = err
			continue
		}
		for _, c := range candidates {
			if c.node == nil || !accepted.Has(externalNodeName(c.node.StateNode)) {
				continue
			}
			c.node.Add(ctx, p, s.cachedPodData[p.UID], c.requirements, volumes, c.allocation)
			s.recordExternalPlacement(p, externalNodeName(c.node.StateNode))
			return nil
		}
	}
	if lastErr != nil {
		return lastErr
	}
	return fmt.Errorf("failed scheduling pod to existing nodes")
}

func (s *Scheduler) filterNodeClaim(ctx context.Context, p *corev1.Pod, n *NodeClaim, reqs scheduling.Requirements, instanceTypes cloudprovider.InstanceTypes, relaxMinValues bool) (scheduling.Requirements, cloudprovider.InstanceTypes, error) {
	if !s.requiresExternalCheck(p) {
		return reqs, instanceTypes, nil
	}
	request, profiles := s.externalRequest(p, n.hostname)
	remaining, canNarrow, err := s.evaluateInstanceTypes(ctx, request, profiles, n, reqs, instanceTypes)
	if err == nil {
		err = applyExternalMinValues(reqs, remaining, relaxMinValues)
		if err == nil {
			return reqs, remaining, nil
		}
	}
	if !canNarrow || ctx.Err() != nil {
		return nil, nil, err
	}

	// A type with several offerings may contain both feasible and infeasible
	// realizations. We can preserve that type by tightening the common
	// NodeClaim requirements to an offering domain that the provider can
	// actually enforce. Check all types under each such narrower requirement.
	podRequests := s.cachedPodData[p.UID].Requests
	totalRequests := resources.Merge(n.Spec.Resources.Requests, podRequests)
	lastErr := err
	for _, narrowed := range narrowedOfferingRequirements(n, reqs, instanceTypes) {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		eligible, unsatisfiable, err := filterInstanceTypesByRequirements(instanceTypes, narrowed, p, podRequests, n.daemonOverheadGroups, totalRequests, relaxMinValues)
		if err != nil {
			continue
		}
		if relaxMinValues {
			for key, value := range unsatisfiable {
				narrowed.Get(key).SetMinValues(value)
			}
		}
		remaining, _, err := s.evaluateInstanceTypes(ctx, request, profiles, n, narrowed, eligible)
		if err != nil {
			lastErr = err
			continue
		}
		if err = applyExternalMinValues(narrowed, remaining, relaxMinValues); err != nil {
			lastErr = err
			continue
		}
		return narrowed, remaining, nil
	}
	return nil, nil, lastErr
}

// evaluateInstanceTypes batches alternatives by instance type. Each alternative
// includes every launchable offering available under the common requirements.
// canNarrow signals that an offering-specific retry might yield a better result.
func (s *Scheduler) evaluateInstanceTypes(ctx context.Context, request simulation.Request, profiles []string, n *NodeClaim, reqs scheduling.Requirements, instanceTypes cloudprovider.InstanceTypes) (cloudprovider.InstanceTypes, bool, error) {
	canNarrow := false
	for _, it := range instanceTypes {
		node := virtualNode(n, reqs, cloudprovider.InstanceTypes{it})
		if len(node.Variants) != 0 {
			canNarrow = canNarrow || len(node.Variants) > 1
			request.Alternatives = append(request.Alternatives, simulation.Alternative{ID: it.Name, VirtualNode: &node})
		}
	}
	if len(request.Alternatives) == 0 {
		return nil, false, fmt.Errorf("no launchable instance type for external scheduling simulation")
	}
	accepted, err := s.evaluateExternal(ctx, request, profiles)
	if err != nil {
		// A service error cannot be fixed by narrowing an offering. A negative
		// feasibility verdict on all alternatives can.
		return nil, canNarrow && accepted != nil, err
	}
	return lo.Filter(instanceTypes, func(it *cloudprovider.InstanceType, _ int) bool { return accepted.Has(it.Name) }), canNarrow, nil
}

func applyExternalMinValues(reqs scheduling.Requirements, instanceTypes cloudprovider.InstanceTypes, relaxMinValues bool) error {
	if !reqs.HasMinValues() {
		return nil
	}
	_, unsatisfiable, err := instanceTypes.SatisfiesMinValues(reqs)
	if err != nil && !relaxMinValues {
		return fmt.Errorf("external scheduler filtered out instance type flexibility, %w", err)
	}
	if relaxMinValues {
		for key, value := range unsatisfiable {
			reqs.Get(key).SetMinValues(value)
		}
	}
	return nil
}

func narrowedOfferingRequirements(n *NodeClaim, reqs scheduling.Requirements, instanceTypes cloudprovider.InstanceTypes) []scheduling.Requirements {
	type candidate struct {
		requirements scheduling.Requirements
		price        float64
		key          string
	}
	seen := map[string]candidate{}
	for _, it := range instanceTypes {
		if len(virtualNode(n, reqs, cloudprovider.InstanceTypes{it}).Variants) <= 1 {
			continue
		}
		for _, offering := range it.Offerings {
			if !externalOfferingLaunchable(n, offering) || !reqs.IsCompatible(offering.Requirements, scheduling.AllowUndefinedWellKnownLabels) {
				continue
			}
			narrowed := scheduling.NewNodeSelectorRequirementsWithMinValues(reqs.NodeSelectorRequirements()...)
			narrowed.Add(offering.Requirements.Values()...)
			key := canonicalRequirementKey(narrowed.NodeSelectorRequirements())
			if current, ok := seen[key]; !ok || current.price > offering.Price {
				seen[key] = candidate{requirements: narrowed, price: offering.Price, key: key}
			}
		}
	}
	ordered := lo.Values(seen)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].price != ordered[j].price {
			return ordered[i].price < ordered[j].price
		}
		return ordered[i].key < ordered[j].key
	})
	return lo.Map(ordered, func(c candidate, _ int) scheduling.Requirements { return c.requirements })
}

func externalOfferingLaunchable(n *NodeClaim, offering *cloudprovider.Offering) bool {
	// A terminate-first simulation may have credited the candidate's reserved
	// slot, which becomes available only after it is deleted.
	return offering.Launchable() || (offering.Available && offering.Compatible && n.creditReservationCapacity[offering.ReservationID()] > 0)
}

// virtualNode produces all launchable offering variants of the given type set.
// Karpenter's NodeClaim expresses a type list and common requirements; the
// service must approve every possible realization of the resulting NodeClaim.
func virtualNode(n *NodeClaim, reqs scheduling.Requirements, instanceTypes cloudprovider.InstanceTypes) simulation.VirtualNode {
	result := simulation.VirtualNode{Name: n.hostname}
	for _, it := range instanceTypes {
		var dsResources corev1.ResourceList
		var dsPods []*corev1.Pod
		for _, group := range n.daemonOverheadGroups {
			if lo.Contains(group.InstanceTypes, it) {
				dsResources = group.DaemonOverhead
				dsPods = lo.Map(group.DaemonPods, func(p *corev1.Pod, _ int) *corev1.Pod { return simulationPod(p) })
				break
			}
		}
		for _, group := range it.AllocatableOfferingsList() {
			for _, offering := range group.Offerings {
				// Include credited reservations in terminate-first simulations.
				if !externalOfferingLaunchable(n, offering) {
					continue
				}
				if !reqs.IsCompatible(offering.Requirements, scheduling.AllowUndefinedWellKnownLabels) {
					continue
				}
				requirements := scheduling.NewRequirements(reqs.Values()...)
				requirements.Add(it.Requirements.Values()...)
				requirements.Add(scheduling.NewRequirement(corev1.LabelInstanceTypeStable, corev1.NodeSelectorOpIn, it.Name))
				if requirements.Intersects(offering.Requirements) != nil {
					continue
				}
				requirements.Add(offering.Requirements.Values()...)
				labels := lo.Assign(n.Labels)
				for key, requirement := range requirements {
					if requirement.Operator() == corev1.NodeSelectorOpIn && requirement.Len() == 1 {
						labels[key] = requirement.Any()
					}
				}
				labels[corev1.LabelHostname] = n.hostname
				labels[corev1.LabelInstanceTypeStable] = it.Name
				node := corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: n.hostname, Labels: labels, Annotations: n.Annotations},
					Spec:       corev1.NodeSpec{Taints: n.Spec.Taints},
					Status: corev1.NodeStatus{
						Capacity:    lo.Assign(it.Capacity, offering.CapacityOverride),
						Allocatable: group.Allocatable,
						Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					},
				}
				result.Variants = append(result.Variants, simulation.NodeVariant{
					Node: node, NodeClassRef: n.Spec.NodeClassRef,
					Requirements:    requirements.NodeSelectorRequirements(),
					DaemonResources: dsResources, DaemonPods: dsPods,
				})
			}
		}
	}
	return result
}

// ExternalLaunchOptionsSubsetOf verifies that every realization of this
// replacement was also covered by the latest successful external simulation.
// Instance type names alone cannot capture changes in zones, capacities, or
// custom labels across consolidation validation passes.
func (n *NodeClaim) ExternalLaunchOptionsSubsetOf(current *NodeClaim) bool {
	proposed := virtualNode(n, n.Requirements, n.InstanceTypeOptions)
	validated := virtualNode(current, current.Requirements, current.InstanceTypeOptions)
	if len(proposed.Variants) == 0 {
		return false
	}
	keys := sets.New[string]()
	for _, variant := range validated.Variants {
		if key := launchVariantKey(variant); key != "" {
			keys.Insert(key)
		}
	}
	for _, variant := range proposed.Variants {
		if !keys.Has(launchVariantKey(variant)) {
			return false
		}
	}
	return true
}

func launchVariantKey(variant simulation.NodeVariant) string {
	// The simulated hostname is different in every Solve. minValues is a
	// constraint on the set of possible instance types, not an individual
	// realization's labels.
	delete(variant.Node.Labels, corev1.LabelHostname)
	variant.Requirements = lo.Filter(variant.Requirements, func(req v1.NodeSelectorRequirementWithMinValues, _ int) bool {
		return req.Key != corev1.LabelHostname
	})
	variant.Requirements = canonicalRequirements(variant.Requirements)
	// A fresh evaluation includes current DaemonSet resources and workload
	// placements. Compare the launch options themselves.
	data, err := json.Marshal(struct {
		Labels       map[string]string
		Taints       []corev1.Taint
		NodeClassRef *v1.NodeClassReference
		Requirements []v1.NodeSelectorRequirementWithMinValues
		Allocatable  corev1.ResourceList
		Capacity     corev1.ResourceList
	}{
		Labels: variant.Node.Labels, Taints: variant.Node.Spec.Taints,
		NodeClassRef: variant.NodeClassRef, Requirements: variant.Requirements,
		Allocatable: variant.Node.Status.Allocatable, Capacity: variant.Node.Status.Capacity,
	})
	if err != nil {
		return ""
	}
	return string(data)
}

// canonicalRequirements sorts the serialized selectors and omits flexibility
// counts, which describe the candidate set rather than an individual offering.
func canonicalRequirements(reqs []v1.NodeSelectorRequirementWithMinValues) []v1.NodeSelectorRequirementWithMinValues {
	for i := range reqs {
		reqs[i].MinValues = nil
		sort.Strings(reqs[i].Values)
	}
	sort.Slice(reqs, func(i, j int) bool {
		if reqs[i].Key != reqs[j].Key {
			return reqs[i].Key < reqs[j].Key
		}
		return reqs[i].Operator < reqs[j].Operator
	})
	return reqs
}

func canonicalRequirementKey(reqs []v1.NodeSelectorRequirementWithMinValues) string {
	data, err := json.Marshal(canonicalRequirements(reqs))
	if err != nil {
		return ""
	}
	return string(data)
}
