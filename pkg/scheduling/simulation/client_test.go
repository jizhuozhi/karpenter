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

package simulation

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
)

func configuration(name string, spec v1alpha1.SchedulerSimulationConfigurationSpec) *v1alpha1.SchedulerSimulationConfiguration {
	return &v1alpha1.SchedulerSimulationConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       spec,
	}
}

func testClient(t *testing.T, configurations ...client.Object) *Client {
	t.Helper()
	c, err := NewClient(t.Context(), fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(configurations...).Build())
	if err != nil {
		t.Fatalf("creating simulation client: %v", err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func testRequest() Request {
	return Request{
		SimulationID:      "simulation-1",
		SchedulerName:     "numa-scheduler",
		ExistingNodeNames: []string{"node-1"},
		RemovedNodeNames:  []string{"node-2"},
		RemovedPodUIDs:    []types.UID{"pod-2"},
		Placements: []Placement{{
			Pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "workload", Namespace: "default"},
				Spec:       corev1.PodSpec{SchedulerName: "numa-scheduler"},
			},
			NodeName: "node-1",
		}},
		Alternatives: []Alternative{
			{ID: "first"},
			{
				ID:             "second",
				TargetNodeName: "hypothetical",
				VirtualNode: &VirtualNode{Name: "hypothetical", Variants: []NodeVariant{
					{Node: corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "hypothetical"}}},
				}},
			},
		},
	}
}

func TestNewClientRouting(t *testing.T) {
	service := &v1alpha1.SchedulerSimulationClientConfig{
		Service: &v1alpha1.SchedulerSimulationServiceReference{
			Name: new("simulation"), Namespace: new("kube-system"),
		},
	}
	c := testClient(t,
		configuration(corev1.DefaultSchedulerName, v1alpha1.SchedulerSimulationConfigurationSpec{ClientConfig: service}),
		configuration("numa-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig:  service,
			FailurePolicy: new(v1alpha1.SchedulerSimulationFailurePolicyIgnore),
		}),
		configuration("invalid-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{}),
	)
	if !c.HasScheduler("") || !c.HasScheduler(corev1.DefaultSchedulerName) || !c.HasScheduler("numa-scheduler") || c.HasScheduler("missing") {
		t.Fatal("unexpected profile routing")
	}
	if c.AllowsFallback("") || !c.AllowsFallback("numa-scheduler") || c.AllowsFallback("missing") {
		t.Fatal("fallback must require an explicit Ignore policy")
	}
	e := c.endpoints["numa-scheduler"]
	if e.url != "https://simulation.kube-system.svc:443/v1/simulate" || e.client.Timeout != 5*time.Second {
		t.Fatalf("unexpected service endpoint %q or timeout %v", e.url, e.client.Timeout)
	}
	req := testRequest()
	req.SchedulerName = "invalid-scheduler"
	if _, err := c.Evaluate(t.Context(), req); err == nil {
		t.Fatal("malformed configuration must fail evaluation")
	}
	if c.endpoints[corev1.DefaultSchedulerName].err != nil {
		t.Fatal("malformed configuration affected unrelated profile")
	}
}

func TestEvaluateHTTPS(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" || r.URL.Path != "/v1/simulate" {
			t.Error("unexpected request method, content type, or path")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decoding request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.APIVersion != APIVersion || req.SchedulerName != "numa-scheduler" || len(req.Alternatives) != 2 || len(req.Placements) != 1 || req.Placements[0].Pod.Name != "workload" {
			t.Error("unexpected request contents")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(req.ExistingNodeNames) != 1 || req.ExistingNodeNames[0] != "node-1" || len(req.RemovedNodeNames) != 1 || req.RemovedNodeNames[0] != "node-2" || len(req.RemovedPodUIDs) != 1 || req.RemovedPodUIDs[0] != "pod-2" {
			t.Error("unexpected snapshot contents")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		alternative := req.Alternatives[1]
		if alternative.TargetNodeName != "hypothetical" || alternative.VirtualNode == nil || alternative.VirtualNode.Name != "hypothetical" || len(alternative.VirtualNode.Variants) != 1 {
			t.Error("unexpected virtual-node alternative")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(Response{
			APIVersion:   APIVersion,
			SimulationID: req.SimulationID,
			Results: []Result{
				{ID: "second", Status: StatusUnknown, Message: "topology unavailable"},
				{ID: "first", Status: StatusSchedulable},
			},
		}); err != nil {
			t.Errorf("encoding response: %v", err)
		}
	})
	cert, caBundle := testCertificate(t)
	endpoint := "https://simulator.example.test/v1/simulate"
	c := testClient(t, configuration("numa-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
			URL:      &endpoint,
			CABundle: caBundle,
		},
	}))

	attachTLSPipe(c, cert, handler)
	results, err := c.Evaluate(t.Context(), testRequest())
	if err != nil {
		t.Fatalf("evaluating service: %v", err)
	}
	if len(results) != 2 || results[0].ID != "first" || results[0].Status != StatusSchedulable || results[1].ID != "second" || results[1].Status != StatusUnknown || results[1].Message != "topology unavailable" {
		t.Fatalf("unexpected results: %+v", results)
	}
	withoutTrust := testClient(t, configuration("numa-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &endpoint},
	}))
	attachTLSPipe(withoutTrust, cert, handler)
	_, err = withoutTrust.Evaluate(t.Context(), testRequest())
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); !ok {
		t.Fatalf("expected certificate verification error, got %v", err)
	}
	// Exercise both chain verification and hostname verification with a
	// certificate for simulator.example.test on a different DNS name.
	wrongHost := "https://other.example.test/v1/simulate"
	wrongName := testClient(t, configuration("numa-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &wrongHost, CABundle: caBundle},
	}))
	attachTLSPipe(wrongName, cert, handler)
	if _, err := wrongName.Evaluate(t.Context(), testRequest()); !errors.As(err, new(x509.HostnameError)) {
		t.Fatalf("expected hostname mismatch, got %v", err)
	}
	noVerify := testClient(t, configuration("numa-scheduler", v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &wrongHost, NoVerify: true},
	}))
	attachTLSPipe(noVerify, cert, handler)
	if _, err := noVerify.Evaluate(t.Context(), testRequest()); err != nil {
		t.Fatalf("explicit noVerify should accept the test certificate: %v", err)
	}
}

func TestNoVerifyEndpointTLS(t *testing.T) {
	url := "https://simulator.example.test/v1/simulate"
	c := testClient(t,
		configuration("verified", v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &url},
		}),
		configuration("test-only", v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &url, NoVerify: true},
		}),
	)
	for name, e := range c.endpoints {
		if e.err != nil || e.url != url {
			t.Fatalf("%s: invalid endpoint %q: %v", name, e.url, e.err)
		}
		tr := e.client.Transport.(*http.Transport)
		if tr.TLSClientConfig.InsecureSkipVerify != (name == "test-only") {
			t.Fatalf("%s: TLS verification setting leaked between endpoints", name)
		}
		if tr.Proxy != nil || tr.TLSClientConfig.MinVersion < tls.VersionTLS12 || e.client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
			t.Fatalf("%s: request protections changed", name)
		}
	}
	_, ca := testCertificate(t)
	if _, _, err := newEndpoint(v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
			URL: &url, NoVerify: true, CABundle: ca,
		},
	}); err == nil || !strings.Contains(err.Error(), "noVerify") {
		t.Fatalf("expected noVerify/caBundle conflict, got %v", err)
	}
	if _, _, err := newEndpoint(v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: new("http://example.test"), NoVerify: true},
	}); err == nil {
		t.Fatal("noVerify must not enable plaintext HTTP")
	}
}

// Attach an in-memory TLS peer to exercise the actual TLS transport and HTTP
// exchange without requiring a listener on the host network.
func attachTLSPipe(c *Client, cert tls.Certificate, handler http.Handler) {
	c.endpoints["numa-scheduler"].client.Transport.(*http.Transport).DialContext = func(context.Context, string, string) (net.Conn, error) {
		clientConn, serverConn := net.Pipe()
		go func() {
			defer serverConn.Close()
			// Exercise verification failure over net.Pipe. TLS 1.3's alert
			// and handshake writes can deadlock on this unbuffered connection.
			tlsConn := tls.Server(serverConn, &tls.Config{ //nolint:gosec
				Certificates: []tls.Certificate{cert},
				MinVersion:   tls.VersionTLS12,
				MaxVersion:   tls.VersionTLS12,
			})
			_ = tlsConn.SetDeadline(time.Now().Add(5 * time.Second))
			req, err := http.ReadRequest(bufio.NewReader(tlsConn))
			if err != nil {
				return
			}
			defer req.Body.Close()
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)
			resp := recorder.Result()
			defer resp.Body.Close()
			resp.Close = true
			_ = resp.Write(tlsConn)
		}()
		return clientConn, nil
	}
}

func testCertificate(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "simulator.example.test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Minute),
		DNSNames:              []string{"simulator.example.test"},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: privateKey}, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestEvaluateInvalidResponse(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		statusCode int
	}{
		{name: "invalid JSON", body: "not JSON"},
		{name: "wrong version", body: `{"apiVersion":"simulation.karpenter.sh/v2","simulationID":"simulation-1","results":[]}`},
		{name: "wrong simulation ID", body: `{"apiVersion":"` + APIVersion + `","simulationID":"another","results":[]}`},
		{name: "missing result", body: `{"apiVersion":"` + APIVersion + `","simulationID":"simulation-1","results":[{"id":"first","status":"Schedulable"}]}`},
		{name: "duplicate result", body: `{"apiVersion":"` + APIVersion + `","simulationID":"simulation-1","results":[{"id":"first","status":"Schedulable"},{"id":"first","status":"Schedulable"}]}`},
		{name: "unexpected result", body: `{"apiVersion":"` + APIVersion + `","simulationID":"simulation-1","results":[{"id":"first","status":"Schedulable"},{"id":"other","status":"Schedulable"}]}`},
		{name: "invalid status", body: `{"apiVersion":"` + APIVersion + `","simulationID":"simulation-1","results":[{"id":"first","status":"true"},{"id":"second","status":"Schedulable"}]}`},
		{name: "oversized response", body: strings.Repeat("a", maxResponseBytes+1)},
		{name: "HTTP failure", statusCode: http.StatusServiceUnavailable, body: "internal details"},
		{name: "redirect", statusCode: http.StatusTemporaryRedirect, body: "redirect"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := tc.statusCode
			if status == 0 {
				status = http.StatusOK
			}
			e := endpoint{url: "https://example.test/simulate", client: &http.Client{
				Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: status,
						Body:       io.NopCloser(strings.NewReader(tc.body)),
					}, nil
				}),
			}}
			if _, err := e.evaluate(t.Context(), testRequest()); err == nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
}

func TestEvaluateCancellation(t *testing.T) {
	url := "https://example.test/simulate"
	endpointURL, httpClient, err := newEndpoint(v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig:   &v1alpha1.SchedulerSimulationClientConfig{URL: &url},
		TimeoutSeconds: new(int32(1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if httpClient.Timeout != time.Second {
		t.Fatal("configured request timeout was ignored")
	}
	if err := httpClient.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatal("client must refuse redirects")
	}
	httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	e := endpoint{url: endpointURL, client: httpClient}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := e.evaluate(ctx, testRequest()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}
}

// Supply response headers in memory while exercising the full Evaluate path.
func snapshotClient(t *testing.T, tokens func(Request) []string) *Client {
	t.Helper()
	spec := v1alpha1.SchedulerSimulationConfigurationSpec{
		ClientConfig:  &v1alpha1.SchedulerSimulationClientConfig{URL: new("https://example.test/simulate")},
		FailurePolicy: new(v1alpha1.SchedulerSimulationFailurePolicyIgnore),
	}
	c := testClient(t, configuration("topology-aware-scheduler", spec), configuration("numa-scheduler", spec))
	for _, e := range c.endpoints {
		e.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			var req Request
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return nil, err
			}
			h := make(http.Header)
			for _, token := range tokens(req) {
				h.Add("X-NUMA-Snapshot", token)
			}
			response := Response{APIVersion: APIVersion, SimulationID: req.SimulationID}
			for _, a := range req.Alternatives {
				response.Results = append(response.Results, Result{ID: a.ID, Status: StatusSchedulable})
			}
			body, err := json.Marshal(response)
			if err != nil {
				return nil, err
			}
			return &http.Response{StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(bytes.NewReader(body))}, nil
		})
	}
	return c
}

func TestNUMASnapshotPin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []string
	}{
		{"missing", nil}, {"blank", []string{" "}}, {"duplicate", []string{"a", "a"}},
		{"merged", []string{"a,b"}}, {"changed", []string{"b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := testRequest()
			req.SchedulerName = "topology-aware-scheduler"
			tokens := []string{"a"}
			c := snapshotClient(t, func(Request) []string { return tokens })
			if !c.AllowsFallback(req.SchedulerName) {
				t.Fatal("pinning must preserve the caller's configured failure policy")
			}
			for range 2 {
				if _, err := c.Evaluate(t.Context(), req); err != nil {
					t.Fatal(err)
				}
			}
			for _, next := range [][]string{tc.values, {"a"}} {
				tokens = next
				results, err := c.Evaluate(t.Context(), req)
				if err == nil || !strings.Contains(err.Error(), "X-NUMA-Snapshot") || results != nil {
					t.Fatalf("expected snapshot rejection, got %+v, %v", results, err)
				}
			}
			tokens = nil
			if _, err := c.Evaluate(t.Context(), testRequest()); err != nil {
				t.Fatalf("unrelated profile affected: %v", err)
			}
			tokens = []string{"b"}
			fresh := snapshotClient(t, func(Request) []string { return tokens })
			if _, err := fresh.Evaluate(t.Context(), req); err != nil {
				t.Fatalf("new client inherited previous pins: %v", err)
			}
			req.SimulationID = "other"
			if _, err := c.Evaluate(t.Context(), req); err != nil {
				t.Fatalf("other simulation affected: %v", err)
			}
		})
	}
}

func TestNUMASnapshotConcurrentCandidates(t *testing.T) {
	// Alternate between two simulated servers. A client can accept results
	// from either server first, but it must never accept results from both.
	c := snapshotClient(t, func(r Request) []string { return []string{r.Alternatives[0].ID} })
	var wg sync.WaitGroup
	accepted := make(chan string, 32)
	for i := range cap(accepted) {
		token := []string{"a", "b"}[i%2]
		wg.Go(func() {
			req := Request{SchedulerName: "topology-aware-scheduler", SimulationID: "concurrent", Alternatives: []Alternative{{ID: token}}}
			if _, err := c.Evaluate(t.Context(), req); err == nil {
				accepted <- token
			} else if !strings.Contains(err.Error(), "X-NUMA-Snapshot") {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(accepted)
	first, ok := <-accepted
	if !ok {
		t.Fatal("expected at least one successful evaluation")
	}
	for token := range accepted {
		if token != first {
			t.Fatal("one simulation accepted results from different snapshots")
		}
	}
}

func TestInvalidEndpoint(t *testing.T) {
	validURL := "https://simulation.example.test/v1/simulate"
	for _, tc := range []struct {
		name string
		spec v1alpha1.SchedulerSimulationConfigurationSpec
	}{
		{name: "no endpoint"},
		{name: "multiple endpoints", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
				URL: &validURL, Service: &v1alpha1.SchedulerSimulationServiceReference{Name: new("simulation"), Namespace: new("default")},
			},
		}},
		{name: "cleartext URL", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: new("http://simulation.example.test")},
		}},
		{name: "URL credentials", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: new("https://user@simulation.example.test")},
		}},
		{name: "URL query", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: new("https://simulation.example.test?next=example.test")},
		}},
		{name: "URL fragment", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: new("https://simulation.example.test#fragment")},
		}},
		{name: "invalid CA", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{URL: &validURL, CABundle: []byte("not a certificate")},
		}},
		{name: "invalid timeout", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig:   &v1alpha1.SchedulerSimulationClientConfig{URL: &validURL},
			TimeoutSeconds: new(int32(31)),
		}},
		{name: "invalid service port", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
				Service: &v1alpha1.SchedulerSimulationServiceReference{
					Name: new("simulation"), Namespace: new("default"), Port: new(int32(0)),
				},
			},
		}},
		{name: "invalid service name", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
				Service: &v1alpha1.SchedulerSimulationServiceReference{
					Name: new("simulation.other.svc"), Namespace: new("default"),
				},
			},
		}},
		{name: "invalid service path", spec: v1alpha1.SchedulerSimulationConfigurationSpec{
			ClientConfig: &v1alpha1.SchedulerSimulationClientConfig{
				Service: &v1alpha1.SchedulerSimulationServiceReference{
					Name: new("simulation"), Namespace: new("default"), Path: new("relative"),
				},
			},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := newEndpoint(tc.spec); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}
