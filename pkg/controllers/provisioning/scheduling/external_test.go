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

package scheduling_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/clock"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/disruption"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning"
	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/events"
	"sigs.k8s.io/karpenter/pkg/operator/options"
	pscheduling "sigs.k8s.io/karpenter/pkg/scheduling"
	"sigs.k8s.io/karpenter/pkg/scheduling/simulation"
	"sigs.k8s.io/karpenter/pkg/test"
	"sigs.k8s.io/karpenter/pkg/utils/pdb"
)

const testSchedulerName = "numa-scheduler"

type simulationEvaluatorFunc struct {
	fallback bool
	evaluate func(context.Context, simulation.Request) ([]simulation.Result, error)
}

func (e simulationEvaluatorFunc) HasScheduler(name string) bool { return name == testSchedulerName }
func (e simulationEvaluatorFunc) AllowsFallback(string) bool    { return e.fallback }
func (e simulationEvaluatorFunc) CloseIdleConnections()         {}
func (e simulationEvaluatorFunc) Evaluate(ctx context.Context, request simulation.Request) ([]simulation.Result, error) {
	return e.evaluate(ctx, request)
}

func preflightResults(request simulation.Request, verdict func(simulation.Alternative) simulation.Status) []simulation.Result {
	results := make([]simulation.Result, 0, len(request.Alternatives))
	for _, alternative := range request.Alternatives {
		results = append(results, simulation.Result{ID: alternative.ID, Status: verdict(alternative)})
	}
	return results
}

func preflightDestination(request simulation.Request, alternative simulation.Alternative) string {
	if alternative.TargetNodeName != "" {
		return alternative.TargetNodeName
	}
	return request.Placements[len(request.Placements)-1].NodeName
}

type preflightFixture struct {
	kubeClient  client.Client
	cluster     *state.Cluster
	provisioner *provisioning.Provisioner
	provider    *fake.CloudProvider
	clock       clock.Clock
	recorder    events.Recorder
}

func newPreflightFixture(objects ...client.Object) preflightFixture {
	kubeClient := fakeclient.NewClientBuilder().
		WithScheme(scheme.Scheme).
		WithObjects(objects...).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(obj client.Object) []string {
			return []string{obj.(*corev1.Pod).Spec.NodeName}
		}).Build()
	clk := clocktesting.NewFakeClock(time.Now())
	provider := fake.NewCloudProvider()
	cluster := state.NewCluster(clk, kubeClient, provider)
	recorder := events.NewRecorder(record.NewFakeRecorder(100))
	return preflightFixture{
		kubeClient:  kubeClient,
		cluster:     cluster,
		provider:    provider,
		clock:       clk,
		recorder:    recorder,
		provisioner: provisioning.NewProvisioner(kubeClient, recorder, provider, cluster, clk, nil, nil, nil),
	}
}

func preflightContext(t *testing.T, enabled bool) context.Context {
	return options.ToContext(t.Context(), test.Options(test.OptionsFields{
		FeatureGates: test.FeatureGates{SchedulerSimulation: &enabled},
	}))
}

func preflightPod(name, schedulerName, cpu string) *corev1.Pod {
	pod := test.UnschedulablePod(test.PodOptions{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)},
		ResourceRequirements: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
		},
	})
	pod.Spec.SchedulerName = schedulerName
	return pod
}

func preflightNode(name string) *corev1.Node {
	node := test.Node(test.NodeOptions{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Allocatable: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("8"),
			corev1.ResourceMemory: resource.MustParse("8Gi"),
			corev1.ResourcePods:   resource.MustParse("20"),
		},
	})
	node.Namespace = ""
	return node
}

func TestPreflightSchedulerRouting(t *testing.T) {
	for _, tc := range []struct {
		name          string
		enabled       bool
		schedulerName string
		rejected      bool
	}{
		{name: "feature disabled", schedulerName: testSchedulerName},
		{name: "profile unregistered", enabled: true, schedulerName: "other-scheduler"},
		{name: "empty scheduler name routes to default", enabled: true, rejected: true},
		{name: "profile registered", enabled: true, schedulerName: testSchedulerName, rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := preflightContext(t, tc.enabled)
			pod := preflightPod("pod", tc.schedulerName, "1")
			node := preflightNode("existing")
			configuration := func(name string) *v1alpha1.SchedulerSimulationConfiguration {
				return &v1alpha1.SchedulerSimulationConfiguration{
					ObjectMeta: metav1.ObjectMeta{Name: name},
					Spec: v1alpha1.SchedulerSimulationConfigurationSpec{
						ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
							URL: new("https://simulation.invalid/v1/simulate"),
							// Causes configured requests to fail before attempting network I/O.
							CABundle: []byte("invalid PEM"),
						},
					},
				}
			}
			f := newPreflightFixture(test.NodePool(), pod, node, configuration(testSchedulerName), configuration(corev1.DefaultSchedulerName))
			g.Expect(f.cluster.UpdateNode(ctx, node)).To(Succeed())

			results, err := f.provisioner.Schedule(ctx)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(results.NewNodeClaims).To(BeEmpty())
			g.Expect(results.ExternalSimulationUsed).To(Equal(tc.rejected))
			if tc.rejected {
				g.Expect(results.PodErrors).To(HaveLen(1))
				g.Expect(results.ExistingNodes[0].Pods).To(BeEmpty())
			} else {
				g.Expect(results.PodErrors).To(BeEmpty())
				g.Expect(results.ExistingNodes[0].Pods).To(ConsistOf(podNamed(pod.Name)))
			}
		})
	}
}

func TestPreflightHTTPSProvisioning(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, true)
	pod := preflightPod("numa-pod", testSchedulerName, "6")
	node := preflightNode("fragmented")
	const maxLocalCPU = 4
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request simulation.Request
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		if r.Method != http.MethodPost || request.APIVersion != simulation.APIVersion ||
			request.SchedulerName != testSchedulerName || len(request.Placements) != 1 ||
			request.Placements[0].Pod.UID != pod.UID {
			http.Error(w, "unexpected simulation", http.StatusBadRequest)
			return
		}
		cpu := request.Placements[0].Pod.Spec.Containers[0].Resources.Requests.Cpu().Value()
		results := preflightResults(request, func(a simulation.Alternative) simulation.Status {
			if a.VirtualNode == nil {
				if preflightDestination(request, a) != node.Name {
					return simulation.StatusUnknown
				}
				if cpu > maxLocalCPU {
					return simulation.StatusUnschedulable
				}
				return simulation.StatusSchedulable
			}
			for _, variant := range a.VirtualNode.Variants {
				// The actual simulator would resolve this topology from the
				// instance type and the kubelet configuration.
				numaCapacity := maxLocalCPU
				if variant.Node.Labels[corev1.LabelInstanceTypeStable] == "large-numa-domain" {
					numaCapacity = 8
				}
				if cpu > int64(numaCapacity) {
					return simulation.StatusUnschedulable
				}
			}
			return simulation.StatusSchedulable
		})
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(simulation.Response{
			APIVersion:   simulation.APIVersion,
			SimulationID: request.SimulationID,
			Results:      results,
		}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)
	config := &v1alpha1.SchedulerSimulationConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: testSchedulerName},
		Spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
				URL:      new(srv.URL + "/v1/simulate"),
				CABundle: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}),
			},
		},
	}
	f := newPreflightFixture(test.NodePool(), pod, node, config)
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{
		fake.NewInstanceType("two-small-numa-domains", fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"),
		})),
		fake.NewInstanceType("large-numa-domain", fake.WithResources(corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("8"),
		})),
	}
	g.Expect(f.cluster.UpdateNode(ctx, node)).To(Succeed())

	results, err := f.provisioner.Schedule(ctx)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(results.PodErrors).To(BeEmpty())
	g.Expect(results.ExistingNodes[0].Pods).To(BeEmpty())
	g.Expect(results.NewNodeClaims).To(HaveLen(1))
	g.Expect(results.NewNodeClaims[0].InstanceTypeOptions).To(ConsistOf(f.provider.InstanceTypes[1]))

	names, err := f.provisioner.CreateNodeClaims(ctx, results.NewNodeClaims)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(names).To(HaveLen(1))
	nodeClaim := &v1.NodeClaim{}
	g.Expect(f.kubeClient.Get(ctx, client.ObjectKey{Name: names[0]}, nodeClaim)).To(Succeed())
	reqs := pscheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	g.Expect(reqs.Get(corev1.LabelInstanceTypeStable).Values()).To(ConsistOf("large-numa-domain"))
}

func TestPreflightExternalSchedulerFiltersNewCapacity(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	pod := preflightPod("numa-pod", testSchedulerName, "2")
	node := preflightNode("fragmented")
	f := newPreflightFixture(test.NodePool(), node)
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{fake.NewInstanceType("bad-topology"), fake.NewInstanceType("good-topology")}
	g.Expect(f.cluster.UpdateNode(ctx, node)).To(Succeed())

	var rejectedExisting, comparedInstanceTypes bool
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, request simulation.Request) ([]simulation.Result, error) {
		g.Expect(request.SchedulerName).To(Equal(testSchedulerName))
		g.Expect(request.ExistingNodeNames).To(ConsistOf(node.Name))
		g.Expect(request.Placements).To(HaveLen(1))
		g.Expect(request.Placements[0].Pod.UID).To(Equal(pod.UID))
		return preflightResults(request, func(a simulation.Alternative) simulation.Status {
			if a.VirtualNode == nil {
				g.Expect(preflightDestination(request, a)).To(Equal(node.Name))
				rejectedExisting = true
				return simulation.StatusUnschedulable
			}
			g.Expect(a.VirtualNode.Name).To(Equal(preflightDestination(request, a)))
			g.Expect(a.VirtualNode.Variants).NotTo(BeEmpty())
			if len(request.Alternatives) == 2 {
				comparedInstanceTypes = true
			}
			for _, variant := range a.VirtualNode.Variants {
				if variant.Node.Labels[corev1.LabelInstanceTypeStable] != "good-topology" {
					return simulation.StatusUnschedulable
				}
			}
			return simulation.StatusSchedulable
		}), nil
	}}
	scheduler, err := f.provisioner.NewScheduler(ctx, []*corev1.Pod{pod}, f.cluster.DeepCopyNodes().Active(), nil,
		scheduling.WithExternalSimulation(evaluator, []*corev1.Pod{pod}))
	g.Expect(err).NotTo(HaveOccurred())

	results, err := scheduler.Solve(ctx, []*corev1.Pod{pod})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rejectedExisting).To(BeTrue())
	g.Expect(comparedInstanceTypes).To(BeTrue())
	g.Expect(results.PodErrors).To(BeEmpty())
	g.Expect(results.ExistingNodes[0].Pods).To(BeEmpty())
	g.Expect(results.NewNodeClaims).To(HaveLen(1))
	g.Expect(results.NewNodeClaims[0].InstanceTypeOptions).To(ConsistOf(f.provider.InstanceTypes[1]))
}

func TestPreflightExternalSchedulerCanNarrowOfferings(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	const goodZone, badZone = "zone-good", "zone-bad"
	pod := preflightPod("numa-pod", testSchedulerName, "2")
	f := newPreflightFixture(test.NodePool())
	offering := func(zone string) cloudprovider.Offering {
		return cloudprovider.Offering{
			Available: true, Compatible: true, Price: 1,
			Requirements: pscheduling.NewLabelRequirements(map[string]string{
				corev1.LabelTopologyZone: zone,
				v1.CapacityTypeLabelKey:  v1.CapacityTypeOnDemand,
			}),
		}
	}
	it := fake.NewInstanceType("numa-type", fake.WithOfferings(offering(badZone), offering(goodZone)))
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{it}

	var sawWideOfferings, sawNarrowedOfferings bool
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, req simulation.Request) ([]simulation.Result, error) {
		return preflightResults(req, func(a simulation.Alternative) simulation.Status {
			g.Expect(a.VirtualNode.Variants).NotTo(BeEmpty())
			zones := make([]string, 0, len(a.VirtualNode.Variants))
			for _, variant := range a.VirtualNode.Variants {
				g.Expect(variant.Node.Labels[corev1.LabelInstanceTypeStable]).To(Equal(it.Name))
				zones = append(zones, variant.Node.Labels[corev1.LabelTopologyZone])
			}
			if slices.Contains(zones, badZone) {
				sawWideOfferings = sawWideOfferings || slices.Contains(zones, goodZone)
				return simulation.StatusUnschedulable
			}
			g.Expect(zones).To(ConsistOf(goodZone))
			sawNarrowedOfferings = true
			return simulation.StatusSchedulable
		}), nil
	}}
	pods := []*corev1.Pod{pod}
	scheduler, err := f.provisioner.NewScheduler(ctx, pods, nil, nil, scheduling.WithExternalSimulation(evaluator, pods))
	g.Expect(err).NotTo(HaveOccurred())

	results, err := scheduler.Solve(ctx, pods)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sawWideOfferings).To(BeTrue())
	g.Expect(sawNarrowedOfferings).To(BeTrue())
	g.Expect(results.PodErrors).To(BeEmpty())
	g.Expect(results.NewNodeClaims).To(HaveLen(1))
	g.Expect(results.NewNodeClaims[0].InstanceTypeOptions).To(ConsistOf(it))
	g.Expect(results.NewNodeClaims[0].Requirements.Get(corev1.LabelTopologyZone).Values()).To(ConsistOf(goodZone))
}

func TestPreflightExistingPlacementsShareCapacityAcrossSchedulers(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	numaPod := preflightPod("numa-pod", testSchedulerName, "2")
	ordinaryPod := preflightPod("ordinary-pod", corev1.DefaultSchedulerName, "1")
	first := preflightNode("first")
	second := preflightNode("second")
	f := newPreflightFixture(test.NodePool(), first, second)
	g.Expect(f.cluster.UpdateNode(ctx, first)).To(Succeed())
	g.Expect(f.cluster.UpdateNode(ctx, second)).To(Succeed())

	var sawMixedPlacements, sawBatchedDestinations bool
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, request simulation.Request) ([]simulation.Result, error) {
		g.Expect(request.SchedulerName).To(Equal(testSchedulerName))
		g.Expect(request.Placements[0].Pod.UID).To(Equal(numaPod.UID))
		if len(request.Placements) == 2 && len(request.Alternatives) == 2 {
			g.Expect(preflightDestination(request, request.Alternatives[0])).To(Equal(first.Name))
			g.Expect(preflightDestination(request, request.Alternatives[1])).To(Equal(second.Name))
			sawBatchedDestinations = true
		}
		return preflightResults(request, func(a simulation.Alternative) simulation.Status {
			if len(request.Placements) == 2 {
				sawMixedPlacements = true
				g.Expect(request.Placements[0].NodeName).To(Equal(first.Name))
				g.Expect(request.Placements[1].Pod.UID).To(Equal(ordinaryPod.UID))
				if preflightDestination(request, a) == first.Name {
					return simulation.StatusUnschedulable
				}
			}
			return simulation.StatusSchedulable
		}), nil
	}}
	pods := []*corev1.Pod{numaPod, ordinaryPod}
	scheduler, err := f.provisioner.NewScheduler(ctx, pods, f.cluster.DeepCopyNodes().Active(), nil, scheduling.WithExternalSimulation(evaluator, pods))
	g.Expect(err).NotTo(HaveOccurred())

	results, err := scheduler.Solve(ctx, pods)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(sawMixedPlacements).To(BeTrue())
	g.Expect(sawBatchedDestinations).To(BeTrue())
	g.Expect(results.PodErrors).To(BeEmpty())
	g.Expect(results.NewNodeClaims).To(BeEmpty())
	g.Expect(results.ExistingNodes).To(HaveLen(2))
	g.Expect(results.ExistingNodes[0].Pods).To(ConsistOf(podNamed(numaPod.Name)))
	g.Expect(results.ExistingNodes[1].Pods).To(ConsistOf(podNamed(ordinaryPod.Name)))
}

func TestPreflightExternalSchedulerRespectsInstanceTypeFlexibility(t *testing.T) {
	for _, policy := range []options.MinValuesPolicy{options.MinValuesPolicyStrict, options.MinValuesPolicyBestEffort} {
		t.Run(string(policy), func(t *testing.T) {
			g := NewWithT(t)
			ctx := preflightContext(t, false)
			pod := preflightPod("numa-pod", testSchedulerName, "2")
			pool := test.NodePool()
			pool.Spec.Template.Spec.Requirements = []v1.NodeSelectorRequirementWithMinValues{{
				Key:       corev1.LabelInstanceTypeStable,
				Operator:  corev1.NodeSelectorOpIn,
				Values:    []string{"rejected-type", "accepted-type"},
				MinValues: new(2),
			}}
			f := newPreflightFixture(pool)
			f.provider.InstanceTypes = []*cloudprovider.InstanceType{fake.NewInstanceType("rejected-type"), fake.NewInstanceType("accepted-type")}

			evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, request simulation.Request) ([]simulation.Result, error) {
				return preflightResults(request, func(a simulation.Alternative) simulation.Status {
					if a.VirtualNode.Variants[0].Node.Labels[corev1.LabelInstanceTypeStable] == "accepted-type" {
						return simulation.StatusSchedulable
					}
					return simulation.StatusUnschedulable
				}), nil
			}}
			pods := []*corev1.Pod{pod}
			scheduler, err := f.provisioner.NewScheduler(ctx, pods, nil, nil,
				scheduling.WithExternalSimulation(evaluator, pods), scheduling.MinValuesPolicy(policy))
			g.Expect(err).NotTo(HaveOccurred())

			results, err := scheduler.Solve(ctx, pods)
			g.Expect(err).NotTo(HaveOccurred())
			if policy == options.MinValuesPolicyStrict {
				g.Expect(results.PodErrors).To(HaveKey(pod))
				g.Expect(results.NewNodeClaims).To(BeEmpty())
				return
			}
			g.Expect(results.PodErrors).To(BeEmpty())
			g.Expect(results.NewNodeClaims).To(HaveLen(1))
			g.Expect(results.NewNodeClaims[0].InstanceTypeOptions).To(ConsistOf(f.provider.InstanceTypes[1]))
			g.Expect(results.NewNodeClaims[0].Requirements.Get(corev1.LabelInstanceTypeStable).MinValues()).To(HaveValue(Equal(1)))
		})
	}
}

func TestPreflightExternalSchedulerDoesNotOverpackPlannedNodeClaim(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	first := preflightPod("first", testSchedulerName, "2")
	second := preflightPod("second", testSchedulerName, "1")
	f := newPreflightFixture(test.NodePool())
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{fake.NewInstanceType("numa-type")}

	var rejectedPacking, sawReplacement bool
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, req simulation.Request) ([]simulation.Result, error) {
		return preflightResults(req, func(a simulation.Alternative) simulation.Status {
			g.Expect(a.VirtualNode).NotTo(BeNil())
			if len(req.Placements) == 1 {
				return simulation.StatusSchedulable
			}
			g.Expect(req.Placements).To(HaveLen(2))
			g.Expect(req.Placements[0].Pod.UID).To(Equal(first.UID))
			g.Expect(req.Placements[1].Pod.UID).To(Equal(second.UID))
			if req.Placements[0].NodeName == preflightDestination(req, a) {
				rejectedPacking = true
				return simulation.StatusUnschedulable
			}
			sawReplacement = true
			g.Expect(req.VirtualNodes).To(HaveLen(1))
			g.Expect(req.VirtualNodes[0].Name).To(Equal(req.Placements[0].NodeName))
			return simulation.StatusSchedulable
		}), nil
	}}
	pods := []*corev1.Pod{first, second}
	scheduler, err := f.provisioner.NewScheduler(ctx, pods, nil, nil, scheduling.WithExternalSimulation(evaluator, pods))
	g.Expect(err).NotTo(HaveOccurred())

	results, err := scheduler.Solve(ctx, pods)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rejectedPacking).To(BeTrue())
	g.Expect(sawReplacement).To(BeTrue())
	g.Expect(results.PodErrors).To(BeEmpty())
	g.Expect(results.NewNodeClaims).To(HaveLen(2))
	g.Expect(results.NewNodeClaims[0].Pods).To(ConsistOf(podNamed(first.Name)))
	g.Expect(results.NewNodeClaims[1].Pods).To(ConsistOf(podNamed(second.Name)))
}

func TestPreflightExternalSchedulerFailurePolicy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fallback bool
		verdict  simulation.Status
		err      error
		accepted bool
	}{
		{name: "Fail rejects Unknown", verdict: simulation.StatusUnknown},
		{name: "Ignore falls back on Unknown", fallback: true, verdict: simulation.StatusUnknown, accepted: true},
		{name: "Ignore preserves explicit rejection", fallback: true, verdict: simulation.StatusUnschedulable},
		{name: "Fail rejects a service error", err: errors.New("simulation service unavailable")},
		{name: "Ignore falls back on a service error", fallback: true, err: errors.New("simulation service unavailable"), accepted: true},
		{name: "Fail rejects a request timeout without stopping Solve", err: context.DeadlineExceeded},
		{name: "Ignore falls back on a request timeout", fallback: true, err: context.DeadlineExceeded, accepted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctx := preflightContext(t, false)
			pod := preflightPod("numa-pod", testSchedulerName, "2")
			node := preflightNode("existing")
			f := newPreflightFixture(test.NodePool(), node)
			g.Expect(f.cluster.UpdateNode(ctx, node)).To(Succeed())
			f.provider.InstanceTypes = []*cloudprovider.InstanceType{fake.NewInstanceType("new-type")}

			evaluator := simulationEvaluatorFunc{
				fallback: tc.fallback,
				evaluate: func(_ context.Context, req simulation.Request) ([]simulation.Result, error) {
					if tc.err != nil {
						return nil, tc.err
					}
					return preflightResults(req, func(simulation.Alternative) simulation.Status { return tc.verdict }), nil
				},
			}
			pods := []*corev1.Pod{pod}
			scheduler, err := f.provisioner.NewScheduler(ctx, pods, f.cluster.DeepCopyNodes().Active(), nil, scheduling.WithExternalSimulation(evaluator, pods))
			g.Expect(err).NotTo(HaveOccurred())

			results, err := scheduler.Solve(ctx, pods)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(results.NewNodeClaims).To(BeEmpty())
			if tc.accepted {
				g.Expect(results.PodErrors).To(BeEmpty())
				g.Expect(results.ExistingNodes[0].Pods).To(ConsistOf(podNamed(pod.Name)))
			} else {
				g.Expect(results.PodErrors).To(HaveKey(pod))
				g.Expect(results.ExistingNodes[0].Pods).To(BeEmpty())
			}
		})
	}
}

func TestPreflightDisruptionRevalidatesLaunchOptions(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	pod := preflightPod("numa-pod", testSchedulerName, "2")
	f := newPreflightFixture(test.NodePool())
	instanceType := fake.NewInstanceType("standard")
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{instanceType}
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, req simulation.Request) ([]simulation.Result, error) {
		return preflightResults(req, func(simulation.Alternative) simulation.Status { return simulation.StatusSchedulable }), nil
	}}
	newClaim := func() *scheduling.NodeClaim {
		pods := []*corev1.Pod{pod.DeepCopy()}
		scheduler, err := f.provisioner.NewScheduler(ctx, pods, nil, nil, scheduling.WithExternalSimulation(evaluator, pods))
		g.Expect(err).NotTo(HaveOccurred())
		results, err := scheduler.Solve(ctx, pods)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(results.PodErrors).To(BeEmpty())
		g.Expect(results.NewNodeClaims).To(HaveLen(1))
		return results.NewNodeClaims[0]
	}
	initial, revalidated := newClaim(), newClaim()
	g.Expect(initial.ExternalLaunchOptionsSubsetOf(revalidated)).To(BeTrue())

	initial.Requirements.Add(pscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-1"))
	g.Expect(initial.ExternalLaunchOptionsSubsetOf(revalidated)).To(BeTrue())
	revalidated.Requirements.Add(pscheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "test-zone-2"))
	g.Expect(initial.ExternalLaunchOptionsSubsetOf(revalidated)).To(BeFalse())
}

func TestPreflightDisruptionRemovesCandidateResources(t *testing.T) {
	g := NewWithT(t)
	ctx := preflightContext(t, false)
	pool := test.NodePool()
	instanceType := fake.NewInstanceType("standard")
	nodeClaim, candidateNode := test.NodeClaimAndNode(v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			v1.NodePoolLabelKey:            pool.Name,
			v1.NodeRegisteredLabelKey:      "true",
			v1.NodeInitializedLabelKey:     "true",
			corev1.LabelInstanceTypeStable: instanceType.Name,
			v1.CapacityTypeLabelKey:        v1.CapacityTypeOnDemand,
			corev1.LabelTopologyZone:       "test-zone-1",
		}},
		Status: v1.NodeClaimStatus{Allocatable: instanceType.Allocatable(), Capacity: instanceType.Capacity},
	})
	candidateNode.Namespace = ""
	candidateNode.Spec.Taints = nil
	remaining := preflightNode("remaining")
	pod := preflightPod("numa-pod", testSchedulerName, "2")
	pod.Spec.NodeName = candidateNode.Name
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = nil
	f := newPreflightFixture(pool, nodeClaim, candidateNode, remaining, pod)
	f.provider.InstanceTypes = []*cloudprovider.InstanceType{instanceType}
	f.cluster.UpdateNodeClaim(nodeClaim)
	g.Expect(f.cluster.UpdateNode(ctx, candidateNode)).To(Succeed())
	g.Expect(f.cluster.UpdateNode(ctx, remaining)).To(Succeed())

	nodes := f.cluster.DeepCopyNodes()
	idx := slices.IndexFunc(nodes, func(n *state.StateNode) bool { return n.Name() == candidateNode.Name })
	g.Expect(idx).To(BeNumerically(">=", 0))
	limits, err := pdb.NewLimits(ctx, f.kubeClient)
	g.Expect(err).NotTo(HaveOccurred())
	queue := disruption.NewQueue(f.kubeClient, f.recorder, f.cluster, f.clock, f.provisioner, nil)
	candidate, err := disruption.NewCandidate(ctx, f.kubeClient, f.recorder, f.clock, nodes[idx], limits,
		map[string]*v1.NodePool{pool.Name: pool}, map[string]map[string]*cloudprovider.InstanceType{pool.Name: {instanceType.Name: instanceType}},
		queue, disruption.GracefulDisruptionClass)
	g.Expect(err).NotTo(HaveOccurred())

	var called bool
	evaluator := simulationEvaluatorFunc{evaluate: func(_ context.Context, request simulation.Request) ([]simulation.Result, error) {
		called = true
		g.Expect(request.ExistingNodeNames).To(ConsistOf(remaining.Name))
		g.Expect(request.RemovedNodeNames).To(ConsistOf(candidateNode.Name))
		g.Expect(request.RemovedPodUIDs).To(ConsistOf(pod.UID))
		g.Expect(request.Placements).To(HaveLen(1))
		g.Expect(request.Placements[0].Pod.UID).To(Equal(pod.UID))
		g.Expect(request.Placements[0].Pod.Spec.NodeName).To(BeEmpty())
		return preflightResults(request, func(simulation.Alternative) simulation.Status { return simulation.StatusUnschedulable }), nil
	}}
	results, err := disruption.SimulateScheduling(ctx, f.kubeClient, f.cluster, f.provisioner, f.clock, f.recorder,
		[]scheduling.Options{scheduling.WithExternalSimulation(evaluator, []*corev1.Pod{pod})}, disruption.SimulationOptions{}, candidate)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(called).To(BeTrue())
	g.Expect(results.AllNonPendingPodsScheduled()).To(BeFalse())
	g.Expect(results.NewNodeClaims).To(BeEmpty())
}

func podNamed(name string) OmegaMatcher {
	return WithTransform(func(pod *corev1.Pod) string { return pod.Name }, Equal(name))
}
