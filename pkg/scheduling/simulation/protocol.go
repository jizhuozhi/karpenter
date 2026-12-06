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

// Package simulation defines the protocol used to evaluate hypothetical scheduling
// decisions with an external scheduler.
package simulation

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
)

const APIVersion = "simulation.karpenter.sh/v1alpha1"

// Request evaluates alternatives independently against a common hypothetical cluster
// state. The service must evaluate all placements belonging to SchedulerName jointly,
// including resources consumed by placements belonging to other scheduler profiles.
// The request and its alternatives must have no effects on the live cluster or on
// other simulation requests.
type Request struct {
	APIVersion    string `json:"apiVersion"`
	SimulationID  string `json:"simulationID"`
	SchedulerName string `json:"schedulerName"`

	// ExistingNodeNames is the complete set of real nodes available to this simulation.
	// A service obtains their existing pods and topology from its own cluster snapshot.
	// Missing node state makes an evaluation Unknown.
	ExistingNodeNames []string `json:"existingNodeNames"`
	// RemovedNodeNames are real nodes excluded when simulating their removal.
	RemovedNodeNames []string `json:"removedNodeNames,omitempty"`
	// RemovedPodUIDs identify pods whose original placements must be removed from
	// the service's snapshot before applying Placements.
	RemovedPodUIDs []types.UID `json:"removedPodUIDs,omitempty"`

	VirtualNodes []VirtualNode `json:"virtualNodes,omitempty"`
	// Placements are ordered, hypothetical pod bindings pinned to their proposed
	// nodes. The service must account for all earlier placements in the scenario.
	// The final placement is the prospective pod whose destination may vary
	// between alternatives.
	Placements   []Placement   `json:"placements"`
	Alternatives []Alternative `json:"alternatives"`
}

// VirtualNode represents an in-flight or hypothetical node. Each variant represents
// a possible realization. A virtual node with the same name as an included
// real node overlays that node while retaining its existing bound pods. A
// Schedulable result requires the placements of the addressed scheduler to remain feasible for all combinations of the remaining
// variants across virtual nodes. Insufficient information requires Unknown.
type VirtualNode struct {
	Name     string        `json:"name"`
	Variants []NodeVariant `json:"variants"`
}

// NodeVariant describes a possible realization of a virtual node, including its
// resource capacity and label constraints. A variant may represent multiple
// admissible label assignments, all of which must be considered. The service
// may resolve additional scheduler-specific topology using its node class and
// instance type information.
type NodeVariant struct {
	Node         corev1.Node                               `json:"node"`
	NodeClassRef *v1.NodeClassReference                    `json:"nodeClassRef,omitempty"`
	Requirements []v1.NodeSelectorRequirementWithMinValues `json:"requirements,omitempty"`
	// DaemonResources represents resources the node must reserve for DaemonSets.
	// DaemonPods, when provided, describes those workloads for topology-sensitive
	// reservation; the resources must be counted only once.
	DaemonResources corev1.ResourceList `json:"daemonResources,omitempty"`
	DaemonPods      []*corev1.Pod       `json:"daemonPods,omitempty"`
}

type Placement struct {
	// Pod is the pod to place with its original scheduling constraints. NodeName
	// below is its hypothetical destination, independent of any previous binding.
	Pod      *corev1.Pod `json:"pod"`
	NodeName string      `json:"nodeName"`
}

type Alternative struct {
	ID string `json:"id"`
	// If present, VirtualNode replaces the virtual node of the same name in the
	// common scenario or adds a new virtual node. If absent, the common scenario
	// is evaluated without a modification to its virtual nodes.
	VirtualNode *VirtualNode `json:"virtualNode,omitempty"`
	// TargetNodeName, when provided, overrides the destination of the final
	// placement only for this alternative. An empty value retains the destination
	// in the common scenario.
	TargetNodeName string `json:"targetNodeName,omitempty"`
}

type Status string

const (
	StatusSchedulable   Status = "Schedulable"
	StatusUnschedulable Status = "Unschedulable"
	StatusUnknown       Status = "Unknown"
)

type Result struct {
	ID      string `json:"id"`
	Status  Status `json:"status"`
	Message string `json:"message,omitempty"`
}

// Response contains exactly one result for each alternative in the request.
type Response struct {
	APIVersion   string   `json:"apiVersion"`
	SimulationID string   `json:"simulationID"`
	Results      []Result `json:"results"`
}

// DefaultSchedulerName normalizes an empty schedulerName as Kubernetes does
// when defaulting pods.
func DefaultSchedulerName(name string) string {
	if name == "" {
		return corev1.DefaultSchedulerName
	}
	return name
}
