# External scheduler simulation

Karpenter can ask a scheduler-specific service to verify proposed placements in a hypothetical cluster. The service runs the scheduling rules used by that profile. Karpenter chooses feasible placement proposals, launches nodes, and decides whether to consolidate. Kubernetes still performs the actual placement.

## Enable a scheduler profile

For cloud deployments, build your provider's Karpenter controller with this fork of the core module. For example, from a provider checkout adjacent to this checkout, use `go mod edit -replace sigs.k8s.io/karpenter=../karpenter-scheduler-simulation` before building the provider image.

1. Deploy a simulation service implementing the HTTPS API below. For Scheduling Framework plugins, [scheduler-library](https://github.com/kubernetes-sigs/scheduler-library) can provide the in-memory simulation. Use the same profile and plugin implementation as the scheduler. Supply snapshot-aware topology and resource data to custom plugins.
2. Apply `pkg/apis/crds/karpenter.sh_schedulersimulationconfigurations.yaml`. Grant the Karpenter controller `get`, `list`, and `watch` on `schedulersimulationconfigurations.karpenter.sh`. The fork's KWOK chart includes the CRD and RBAC. When running a provider-specific chart, add them to that deployment.
3. Enable `SchedulerSimulation=true` in Karpenter's feature gates. For the KWOK chart, set `settings.featureGates.schedulerSimulation=true`.
4. Create a cluster-scoped configuration named for the Pod's `spec.schedulerName`. An empty scheduler name on a Pod is resolved to `default-scheduler`. A scheduler without a configuration continues to use the built-in simulator.

```yaml
apiVersion: karpenter.sh/v1alpha1
kind: SchedulerSimulationConfiguration
metadata:
  name: numa-scheduler
spec:
  clientConfig:
    service:
      namespace: kube-system
      name: numa-simulation
      port: 8443
      path: /v1/simulate
    # caBundle: <base64-encoded PEM for the service's CA>
  timeoutSeconds: 5
  failurePolicy: Fail
```

The service certificate must cover `numa-simulation.kube-system.svc`. For a service address outside the cluster, use `spec.clientConfig.url` with an absolute HTTPS URL. The service receives full Pod specifications for simulated placements. Limit writes to this CRD to trusted administrators and restrict access to the service to the Karpenter deployment.

By default, Karpenter verifies each server's certificate chain and hostname using the system trust store or the configured `caBundle`. For an isolated test with synthetic workloads, `spec.clientConfig.noVerify: true` disables both checks only for that endpoint. Omit `caBundle` when enabling this option. HTTPS is still mandatory, proxies are disabled, and redirects are rejected. An impersonating server could read Pod specifications and supply false placement decisions. Use verified TLS for production.

## HTTPS protocol

The client sends an HTTPS POST with a JSON object and expects one JSON response. The shared Go types are in `pkg/scheduling/simulation/protocol.go`. The request must be side-effect-free. No real Pods should be bound and no capacity should be reserved outside the evaluation.

```json
{
  "apiVersion": "simulation.karpenter.sh/v1alpha1",
  "simulationID": "018a11a1-54e0-4221-b509-1a860f17c604",
  "schedulerName": "numa-scheduler",
  "existingNodeNames": ["node-a", "node-b"],
  "removedNodeNames": ["node-being-consolidated"],
  "removedPodUIDs": ["pod-original-uid"],
  "placements": [
    {
      "nodeName": "node-a",
      "pod": {
        "metadata": {"name": "inference", "namespace": "ml", "uid": "pod-original-uid"},
        "spec": {
          "schedulerName": "numa-scheduler",
          "containers": [{
            "name": "engine",
            "image": "inference",
            "resources": {
              "requests": {"cpu": "6", "memory": "12Gi"},
              "limits": {"cpu": "6", "memory": "12Gi"}
            }
          }]
        }
      }
    }
  ],
  "alternatives": [
    {"id": "node-a", "targetNodeName": "node-a"},
    {"id": "node-b", "targetNodeName": "node-b"}
  ]
}
```

```json
{
  "apiVersion": "simulation.karpenter.sh/v1alpha1",
  "simulationID": "018a11a1-54e0-4221-b509-1a860f17c604",
  "results": [
    {"id": "node-a", "status": "Unschedulable", "message": "No NUMA domain has six available exclusive CPUs"},
    {"id": "node-b", "status": "Schedulable"}
  ]
}
```

For each alternative, use the following procedure.

1. Start from a fresh copy of the service's cluster snapshot. Keep the named existing nodes, and remove the nodes and original pod assignments named in the request. Keep data about the real Pods currently bound to included nodes. Return `Unknown` if necessary node or plugin state is unavailable.
2. Overlay the common `virtualNodes`, then overlay that alternative's `virtualNode` if present. A virtual node represents either launched capacity that is still initializing or capacity Karpenter could provision. The variants describe allocatable resources, per-offering labels and requirements, NodeClass references, and expected DaemonSet reservations. Existing Pods on a real node with a virtual overlay remain bound. For topology-aware scheduling, resolve the corresponding NUMA or device layout for every remaining variant. Count the DaemonSet overhead once.
3. Replay all `placements` in order, using the alternative's `targetNodeName` as the last placement's destination when present. The service must evaluate the placements for `schedulerName` jointly. All other profiles' placements still consume resources and affect topology. Treat any unknown placement or required state as `Unknown`.
4. Return exactly one result for every alternative ID. `Schedulable` means every remaining combination of virtual node realizations and unresolved label values supports the placements for this profile. `Unschedulable` rejects the alternative. `Unknown` indicates missing inputs or an unsupported simulation.

The client enforces these verdicts while searching existing nodes and narrowing new NodeClaims. If a machine type has several offerings and the combined set fails, the simulator may retry a narrower set represented by shared NodeClaim requirements. Each retained alternative must have passed the configured simulation checks. Consolidation uses the same checks during its normal candidate simulation and revalidation.

## Failure behavior

`Fail` rejects candidates when the service returns `Unknown`, times out, or produces an invalid response. `Ignore` can use the built-in fit checks for those candidates. An explicit `Unschedulable` verdict always rejects the candidate. Keep `Fail` for profiles whose hard constraints require external validation.

The results apply to the hypothetical state at evaluation time. The service needs current topology data and must simulate any state consulted by its plugins, including private CRDs and reservations. A scheduler that reads only real cluster state cannot infer the topology of a hypothetical node. The adapter should report `Unknown` in this case. Successful preflight cannot reserve capacity in the production scheduler or predict kubelet admission after unrelated changes.

## Optional NUMA snapshot validation

This branch requires the `topology-aware-scheduler` endpoint to return one
nonempty `X-NUMA-Snapshot` header on every successful evaluation. Deploy the
scheduler service on all replicas before enabling this client. Keep
`failurePolicy: Fail` to reject missing or changed snapshot identifiers.
A failed validation invalidates later responses for that simulation ID in
the same client. It cannot undo earlier decisions. Other scheduler profiles
continue to use the standard response protocol.

For the matching in-process scheduler service see the
[NUMA deployment guide](https://github.com/jizhuozhi/scheduler-plugins/tree/codex/numa-simulation/docs/numa-simulation).
