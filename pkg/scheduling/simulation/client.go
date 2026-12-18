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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/awslabs/operatorpkg/serrors"
	"github.com/samber/lo"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/apis/v1alpha1"
)

const (
	maxRequestBytes  = 32 << 20
	maxResponseBytes = 4 << 20
)

type endpoint struct {
	url           string
	client        *http.Client
	fallback      bool
	err           error
	checkSnapshot func(string, http.Header) error
}

// Client keeps a fixed set of endpoints and supports concurrent evaluations.
// A new Client is constructed per simulation. Snapshot pins are discarded with
// that Client, never shared across solves or reset by closing idle connections.
type Client struct {
	endpoints     map[string]endpoint
	numaMu        sync.Mutex
	numaSnapshots map[string]string
}

// NewClient loads the scheduler-specific configurations once per simulation.
// A malformed endpoint is reported only when its scheduler is evaluated, so it
// cannot block workloads belonging to other scheduler profiles.
func NewClient(ctx context.Context, kubeClient client.Client) (*Client, error) {
	configurations := &v1alpha1.SchedulerSimulationConfigurationList{}
	if err := kubeClient.List(ctx, configurations); err != nil {
		return nil, fmt.Errorf("listing scheduler simulation configurations, %w", err)
	}

	c := &Client{endpoints: make(map[string]endpoint, len(configurations.Items))}
	for _, configuration := range configurations.Items {
		spec := configuration.Spec
		e := endpoint{fallback: lo.FromPtr(spec.FailurePolicy) == v1alpha1.SchedulerSimulationFailurePolicyIgnore}
		e.url, e.client, e.err = newEndpoint(spec)
		c.endpoints[configuration.Name] = e
	}
	return c, nil
}

// HasScheduler reports whether the profile has opted into external simulation.
func (c *Client) HasScheduler(name string) bool {
	if c == nil {
		return false
	}
	_, ok := c.endpoints[DefaultSchedulerName(name)]
	return ok
}

// AllowsFallback reports whether the scheduler explicitly opted into falling
// back to Karpenter's built-in simulation on errors or Unknown verdicts.
func (c *Client) AllowsFallback(name string) bool {
	if c == nil {
		return false
	}
	return c.endpoints[DefaultSchedulerName(name)].fallback
}

// CloseIdleConnections cleans up connections after the simulation finishes.
func (c *Client) CloseIdleConnections() {
	if c == nil {
		return
	}
	for _, e := range c.endpoints {
		if e.client != nil {
			e.client.CloseIdleConnections()
		}
	}
}

// Evaluate returns exactly one result per requested alternative, in request
// order. The caller applies the configured failure policy to errors and Unknown
// results; an Unschedulable result always rejects the alternative.
func (c *Client) Evaluate(ctx context.Context, req Request) ([]Result, error) {
	req.SchedulerName = DefaultSchedulerName(req.SchedulerName)
	if !c.HasScheduler(req.SchedulerName) {
		return nil, fmt.Errorf("scheduler simulation is not configured for %q", req.SchedulerName)
	}
	e := c.endpoints[req.SchedulerName]
	if req.SchedulerName == "topology-aware-scheduler" {
		e.checkSnapshot = c.pinNUMASnapshot
	}
	results, err := e.evaluate(ctx, req)
	if err != nil {
		return nil, serrors.Wrap(fmt.Errorf("evaluating scheduler simulation, %w", err), "SchedulerSimulationConfiguration", klog.KRef("", req.SchedulerName))
	}
	return results, nil
}

// pinNUMASnapshot runs after response validation, outside all network I/O.
// An empty stored value permanently rejects this simulation, including
// responses still in flight from the original server during a leader change.
// Keep failurePolicy: Fail to prevent the caller from falling back on errors.
func (c *Client) pinNUMASnapshot(id string, header http.Header) error {
	const key = "X-NUMA-Snapshot"
	c.numaMu.Lock()
	defer c.numaMu.Unlock()
	if c.numaSnapshots == nil {
		c.numaSnapshots = make(map[string]string)
	}
	pin, seen := c.numaSnapshots[id]
	if seen && pin == "" {
		return fmt.Errorf("simulation invalidated by an earlier %s error", key)
	}
	values := header.Values(key)
	if len(values) != 1 || values[0] == "" || strings.ContainsAny(values[0], ", \t\r\n") {
		c.numaSnapshots[id] = ""
		return fmt.Errorf("simulation response must contain one non-empty %s token", key)
	}
	if seen && pin != values[0] {
		c.numaSnapshots[id] = ""
		return fmt.Errorf("simulation response %s changed within a simulation", key)
	}
	c.numaSnapshots[id] = values[0]
	return nil
}

func newEndpoint(spec v1alpha1.SchedulerSimulationConfigurationSpec) (string, *http.Client, error) {
	if spec.ClientConfig == nil {
		return "", nil, fmt.Errorf("scheduler simulation client configuration is required")
	}
	cfg := *spec.ClientConfig
	if protocol := lo.FromPtr(cfg.Protocol); protocol != "" && protocol != v1alpha1.SchedulerSimulationProtocolHTTPS {
		return "", nil, fmt.Errorf("unsupported scheduler simulation protocol %q", protocol)
	}
	if policy := lo.FromPtr(spec.FailurePolicy); policy != "" && policy != v1alpha1.SchedulerSimulationFailurePolicyFail && policy != v1alpha1.SchedulerSimulationFailurePolicyIgnore {
		return "", nil, fmt.Errorf("invalid scheduler simulation failure policy %q", policy)
	}
	timeout := v1alpha1.DefaultSchedulerSimulationTimeoutSeconds
	if spec.TimeoutSeconds != nil {
		timeout = *spec.TimeoutSeconds
	}
	if timeout < 1 || timeout > 30 {
		return "", nil, fmt.Errorf("scheduler simulation timeout must be between 1 and 30 seconds")
	}
	targetURL, err := endpointURL(cfg)
	if err != nil {
		return "", nil, err
	}
	if cfg.NoVerify && len(cfg.CABundle) != 0 {
		return "", nil, fmt.Errorf("noVerify cannot be true with a non-empty caBundle")
	}
	tlsConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.NoVerify, //nolint:gosec // Explicit, endpoint-local opt-in for isolated tests.
	}
	if len(cfg.CABundle) != 0 {
		certPool := x509.NewCertPool()
		if !certPool.AppendCertsFromPEM(cfg.CABundle) {
			return "", nil, fmt.Errorf("scheduler simulation CA bundle contains no valid certificates")
		}
		tlsConfig.RootCAs = certPool
	}

	// Keep TLS settings local to this endpoint. Never forward workload
	// specifications to environment proxies or follow redirects.
	transport := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:        tlsConfig,
		ForceAttemptHTTP2:      true,
		MaxIdleConnsPerHost:    8,
		IdleConnTimeout:        30 * time.Second,
		MaxResponseHeaderBytes: 1 << 20,
	}
	return targetURL, &http.Client{
		Transport: transport,
		Timeout:   time.Duration(timeout) * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

func endpointURL(cfg v1alpha1.SchedulerSimulationClientConfig) (string, error) {
	if (cfg.Service == nil) == (cfg.URL == nil) {
		return "", fmt.Errorf("exactly one of scheduler simulation service and URL must be specified")
	}
	if cfg.URL != nil {
		u, err := url.Parse(*cfg.URL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsAny(*cfg.URL, "# \t\r\n") {
			return "", fmt.Errorf("scheduler simulation URL must be an absolute HTTPS URL without credentials, query, or fragment")
		}
		if port := u.Port(); port != "" {
			p, err := strconv.Atoi(port)
			if err != nil || p < 1 || p > 65535 {
				return "", fmt.Errorf("invalid scheduler simulation URL port")
			}
		}
		if len(*cfg.URL) > 2048 {
			return "", fmt.Errorf("scheduler simulation URL exceeds maximum length")
		}
		return u.String(), nil
	}

	service := cfg.Service
	name, namespace := lo.FromPtr(service.Name), lo.FromPtr(service.Namespace)
	if len(validation.IsDNS1123Label(name)) != 0 || len(validation.IsDNS1123Label(namespace)) != 0 {
		return "", fmt.Errorf("invalid scheduler simulation service name or namespace")
	}
	port := v1alpha1.DefaultSchedulerSimulationServicePort
	if service.Port != nil {
		port = *service.Port
	}
	if port < 1 || port > 65535 {
		return "", fmt.Errorf("invalid scheduler simulation service port")
	}
	path := v1alpha1.DefaultSchedulerSimulationServicePath
	if service.Path != nil {
		path = *service.Path
	}
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?# \t\r\n") || len(path) > 1024 {
		return "", fmt.Errorf("invalid scheduler simulation service path")
	}
	return (&url.URL{
		Scheme: "https",
		Host:   net.JoinHostPort(name+"."+namespace+".svc", strconv.Itoa(int(port))),
		Path:   path,
	}).String(), nil
}

func (e endpoint) evaluate(ctx context.Context, req Request) ([]Result, error) {
	if e.err != nil {
		return nil, e.err
	}
	if req.SimulationID == "" || len(req.Alternatives) == 0 {
		return nil, fmt.Errorf("simulation ID and alternatives must be provided")
	}
	expected := make(map[string]int, len(req.Alternatives))
	for i, alternative := range req.Alternatives {
		if _, found := expected[alternative.ID]; alternative.ID == "" || found {
			return nil, fmt.Errorf("empty or duplicate simulation alternative ID")
		}
		expected[alternative.ID] = i
	}

	req.APIVersion = APIVersion
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("encoding simulation request, %w", err)
	}
	if len(payload) > maxRequestBytes {
		return nil, fmt.Errorf("simulation request exceeds maximum size")
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("constructing simulation request, %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	resp, err := e.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("calling simulation service, %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("simulation service returned HTTP status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading simulation response, %w", err)
	}
	if len(body) > maxResponseBytes {
		return nil, fmt.Errorf("simulation response exceeds maximum size")
	}
	var response Response
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("decoding simulation response, %w", err)
	}
	if response.APIVersion != APIVersion || response.SimulationID != req.SimulationID {
		return nil, fmt.Errorf("simulation response has mismatched API version or simulation ID")
	}

	// Ordering of results on the wire is unconstrained, but every alternative
	// must have exactly one explicit verdict.
	results := make([]Result, len(expected))
	for _, result := range response.Results {
		i, found := expected[result.ID]
		if !found || results[i].ID != "" {
			return nil, fmt.Errorf("simulation response has an unexpected or duplicate alternative ID")
		}
		switch result.Status {
		case StatusSchedulable, StatusUnschedulable, StatusUnknown:
		default:
			return nil, fmt.Errorf("simulation response has an invalid status")
		}
		results[i] = result
	}
	if len(response.Results) != len(expected) {
		return nil, fmt.Errorf("simulation response is missing alternatives")
	}
	if e.checkSnapshot != nil {
		if err := e.checkSnapshot(req.SimulationID, resp.Header); err != nil {
			return nil, err
		}
	}
	return results, nil
}
