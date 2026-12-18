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

package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

type SchedulerSimulationProtocol string

const SchedulerSimulationProtocolHTTPS SchedulerSimulationProtocol = "HTTPS"

type SchedulerSimulationFailurePolicy string

const (
	SchedulerSimulationFailurePolicyFail   SchedulerSimulationFailurePolicy = "Fail"
	SchedulerSimulationFailurePolicyIgnore SchedulerSimulationFailurePolicy = "Ignore"
)

const (
	DefaultSchedulerSimulationTimeoutSeconds int32 = 5
	DefaultSchedulerSimulationServicePort    int32 = 443
	DefaultSchedulerSimulationServicePath          = "/v1/simulate"
)

// SchedulerSimulationClientConfig identifies the simulation server and specifies how Karpenter connects to it.
// +kubebuilder:validation:XValidation:rule="has(self.service) != has(self.url)",message="exactly one of service and url must be specified"
// +kubebuilder:validation:XValidation:rule="!has(self.noVerify) || !self.noVerify || !has(self.caBundle) || size(self.caBundle) == 0",message="noVerify cannot be true with a non-empty caBundle"
type SchedulerSimulationClientConfig struct {
	// protocol specifies the transport for simulation requests.
	// +default="HTTPS"
	// +kubebuilder:validation:Enum:=HTTPS
	// +optional
	Protocol *SchedulerSimulationProtocol `json:"protocol,omitempty"`

	// service references an in-cluster simulation server.
	// +optional
	Service *SchedulerSimulationServiceReference `json:"service,omitempty"`

	// url specifies an absolute HTTPS simulation endpoint without credentials, a query, or a fragment.
	// +kubebuilder:validation:MaxLength:=2048
	// +kubebuilder:validation:XValidation:rule="isURL(self) && url(self).getHostname() != ''",message="URL must specify a valid HTTPS host"
	// +kubebuilder:validation:Pattern=`^https://[^/?#@[:space:]]+(/[^?#[:space:]]*)?$`
	// +optional
	URL *string `json:"url,omitempty"`

	// caBundle contains PEM-encoded certificates used to verify the server's TLS certificate.
	// If empty, verification uses the system trust store unless noVerify is true.
	// +optional
	CABundle []byte `json:"caBundle,omitempty"`

	// noVerify disables TLS certificate chain and hostname verification for this
	// endpoint only. HTTPS remains required. This can expose Pod specifications
	// to an impersonating server. Use only for isolated tests without a caBundle.
	// +default=false
	// +optional
	NoVerify bool `json:"noVerify,omitempty"`
}

// SchedulerSimulationServiceReference identifies a Kubernetes Service exposing the simulation API.
type SchedulerSimulationServiceReference struct {
	// namespace is the namespace of the Service.
	// +kubebuilder:validation:MaxLength:=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Namespace *string `json:"namespace,omitempty"`

	// name is the name of the Service.
	// +kubebuilder:validation:MaxLength:=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name *string `json:"name,omitempty"`

	// port is the Service's HTTPS port.
	// +default=443
	// +kubebuilder:validation:Minimum:=1
	// +kubebuilder:validation:Maximum:=65535
	// +optional
	Port *int32 `json:"port,omitempty"`

	// path is the path of the simulation endpoint.
	// +default="/v1/simulate"
	// +kubebuilder:validation:MaxLength:=1024
	// +kubebuilder:validation:Pattern=`^/[^?#[:space:]]*$`
	// +optional
	Path *string `json:"path,omitempty"`
}

type SchedulerSimulationConfigurationSpec struct {
	// clientConfig identifies the external scheduler simulation service.
	// +required
	ClientConfig *SchedulerSimulationClientConfig `json:"clientConfig,omitempty"`

	// timeoutSeconds is the maximum duration of one simulation request.
	// +default=5
	// +kubebuilder:validation:Minimum:=1
	// +kubebuilder:validation:Maximum:=30
	// +optional
	TimeoutSeconds *int32 `json:"timeoutSeconds,omitempty"`

	// failurePolicy defines how Karpenter handles service errors and unknown scheduling results.
	// Fail rejects affected simulation candidates. Ignore allows fallback to the built-in simulation.
	// +default="Fail"
	// +kubebuilder:validation:Enum:=Fail;Ignore
	// +optional
	FailurePolicy *SchedulerSimulationFailurePolicy `json:"failurePolicy,omitempty"`
}

// SchedulerSimulationConfiguration opts a scheduler into external scheduling simulation.
// Its name must equal the schedulerName of the Pods for which it provides simulation.
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:resource:path=schedulersimulationconfigurations,scope=Cluster,categories=karpenter
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description=""
type SchedulerSimulationConfiguration struct {
	metav1.TypeMeta `json:",inline"`
	//nolint:kubeapilinter
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec specifies the endpoint and failure policy for the scheduler profile.
	// +required
	Spec SchedulerSimulationConfigurationSpec `json:"spec,omitzero,omitempty"`
}

// +kubebuilder:object:root=true
type SchedulerSimulationConfigurationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SchedulerSimulationConfiguration `json:"items"`
}
