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

package v1alpha1_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
)

var _ = Describe("SchedulerSimulationConfiguration", func() {
	var config *v1alpha1.SchedulerSimulationConfiguration

	BeforeEach(func() {
		config = &v1alpha1.SchedulerSimulationConfiguration{
			ObjectMeta: metav1.ObjectMeta{Name: "numa-scheduler"},
			Spec: v1alpha1.SchedulerSimulationConfigurationSpec{
				ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
					Service: &v1alpha1.SchedulerSimulationServiceReference{
						Namespace: new("kube-system"),
						Name:      new("simulation-server"),
					},
				},
			},
		}
	})

	It("should default service and failure handling configuration", func() {
		Expect(env.Client.Create(ctx, config)).To(Succeed())
		Expect(config.Spec.ClientConfig.Protocol).To(HaveValue(Equal(v1alpha1.SchedulerSimulationProtocolHTTPS)))
		Expect(config.Spec.ClientConfig.NoVerify).To(BeFalse())
		Expect(config.Spec.ClientConfig.Service.Port).To(HaveValue(Equal(v1alpha1.DefaultSchedulerSimulationServicePort)))
		Expect(config.Spec.ClientConfig.Service.Path).To(HaveValue(Equal(v1alpha1.DefaultSchedulerSimulationServicePath)))
		Expect(config.Spec.TimeoutSeconds).To(HaveValue(Equal(v1alpha1.DefaultSchedulerSimulationTimeoutSeconds)))
		Expect(config.Spec.FailurePolicy).To(HaveValue(Equal(v1alpha1.SchedulerSimulationFailurePolicyFail)))
	})

	It("should allow an HTTPS URL in place of a Service", func() {
		config.Spec.ClientConfig.Service = nil
		config.Spec.ClientConfig.URL = new("https://scheduler.example.com:8443/v1/simulate")
		Expect(env.Client.Create(ctx, config)).To(Succeed())
	})

	It("should allow explicit noVerify with an empty caBundle", func() {
		config.Spec.ClientConfig.NoVerify = true
		Expect(env.Client.Create(ctx, config)).To(Succeed())
		Expect(config.Spec.ClientConfig.NoVerify).To(BeTrue())
	})

	DescribeTable("should reject invalid configuration",
		func(mutate func(*v1alpha1.SchedulerSimulationConfigurationSpec)) {
			mutate(&config.Spec)
			Expect(env.Client.Create(ctx, config)).NotTo(Succeed())
		},
		Entry("missing destination", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service = nil
		}),
		Entry("noVerify with non-empty caBundle", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.NoVerify = true
			spec.ClientConfig.CABundle = []byte("ca")
		}),
		Entry("both a Service and URL", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.URL = new("https://scheduler.example.com")
		}),
		Entry("non-HTTPS URL", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service = nil
			spec.ClientConfig.URL = new("http://scheduler.example.com")
		}),
		Entry("URL with malformed host", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service = nil
			spec.ClientConfig.URL = new("https://:")
		}),
		Entry("URL with credentials", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service = nil
			spec.ClientConfig.URL = new("https://user@scheduler.example.com")
		}),
		Entry("invalid port", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service.Port = new(int32(65536))
		}),
		Entry("invalid path", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Service.Path = new("simulate")
		}),
		Entry("invalid protocol", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.ClientConfig.Protocol = new(v1alpha1.SchedulerSimulationProtocol("HTTP"))
		}),
		Entry("invalid timeout", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.TimeoutSeconds = new(int32(0))
		}),
		Entry("invalid failure policy", func(spec *v1alpha1.SchedulerSimulationConfigurationSpec) {
			spec.FailurePolicy = new(v1alpha1.SchedulerSimulationFailurePolicy("Unknown"))
		}),
	)
})
