# Using mxl-k8s

`mxl-k8s` is the cluster-side complement to
[`dmf-mxl`](https://github.com/dmf-mxl/mxl), the EBU/AMWA Media
eXchange Layer that gives media functions intra-node, zero-copy flow
exchange over tmpfs. `mxl-k8s` turns MXL's cross-node transport
(`libmxl-fabrics`) into a cluster feature so individual media
functions do not have to carry it themselves.

This page shows what a media function needs in order to participate
and what the cluster needs in order to host the control plane. For
project scope and the DMF coverage map see the
[root README](../README.md); for forward-looking features see
[`ROADMAP.md`](../ROADMAP.md).

## Prerequisites

Three independent sets of requirements. Each item is a hard
prerequisite, not a suggestion.

### The media function itself

- Runs as a Linux process, packaged as an OCI container image
  (`linux/amd64` or `linux/arm64`). No host installer, no service
  manager inside the container, no Windows-only binaries.
- Links `libmxl` directly via the C ABI, via the Go binding
  [`go-mxl`](https://github.com/qvest-digital/go-mxl), or any other
  language binding upstream ships. The container base image must
  have a glibc compatible with the libmxl build.
- Runs with the `IPC_LOCK` and `SYS_RESOURCE` Linux capabilities
  (granted by the pod manifest). libmxl uses `mlock` to pin the
  grain ring into RAM so libmxl-fabrics can register it for
  zero-copy transport. The entrypoint must not drop these
  capabilities, and the container must not execute setuid / setcap
  binaries that would reset them.
- Lifecycle: long-lived foreground process. Honour `SIGTERM` so
  libmxl FlowWriter can close cleanly (closing removes the
  on-disk flow files) and consumer FlowReader handles can release
  before the pod ends.
- Logs to stdout / stderr so `kubectl logs` and any cluster log
  aggregator work without extra plumbing.
- Reads its configuration from environment variables or a mounted
  file. The flow UUID a producer creates, and the flow UUID a
  consumer opens, must be set at startup. No interactive prompts.
- Consumer-side only: must tolerate `LD_PRELOAD` injection through
  the consumer pod's initContainer pattern. The kernel strips
  `LD_PRELOAD` for setuid / fully statically linked binaries, and
  any entrypoint that wipes the environment defeats the shim.
- Container image is published to a registry the cluster's nodes
  can pull from (public, or private with `imagePullSecrets`
  configured out-of-band).

### The Kubernetes cluster

- Kubernetes v1.30 or later (the Helm chart's `kubeVersion`).
- Admission / Pod Security policy permits, on the pods that opt
  into MXL, all of: `hostPath` volumes, `IPC_LOCK` and
  `SYS_RESOURCE` capabilities, and `hostNetwork: true` for the
  gateway DaemonSet.
- Helm CLI 3.8 or later on the install host (OCI chart pull
  requires it).
- Cluster nodes can pull from
  `ghcr.io/qvest-digital/mxl-k8s/...`, either directly or through
  a registry mirror.

### Each node host

- Linux kernel 5.17 or later. The agent's `fanotify` watcher needs
  `FAN_REPORT_DFID_NAME`, added in 5.17.
- `/run/mxl/domain` available on the host filesystem. The Helm
  chart does not provision this today. The KIND demo relies on
  Kubernetes `hostPath` with `DirectoryOrCreate`. A production
  deployment should back the directory with a `tmpfs` mount, via
  `systemd-tmpfiles.d(5)` or a small node-init DaemonSet, or run the
  chart with `mxlfs.enabled=true`: the agent then mounts an
  [mxlfs](https://github.com/danielclasen/mxlfs) on every domain
  directory itself, which needs the mxlfs kernel module on the node.
  mxlfs adds placeholders for flows a node does not hold, so a consumer
  needs neither the shim nor an `MxlReceiver` to get a flow mirrored,
  and `MxlFlowRedundancySet`s. The chart's values reference describes
  what it changes.
  With mxlfs, MXL pods take the domain through the agent's CSI volume
  (`agent.csi.enabled`, driver `mxl.qvest-digital.com`, volume
  attributes `domain` and `access`). The agent refuses to publish it
  until it has mounted the domain or left it plain. A pod that mounts
  the domain directory as a `hostPath` can start before the agent, as
  after a node restart, and create a flow in the plain directory; the
  agent then leaves that domain plain and records a `MxlfsUnavailable`
  warning event on the Node. The agent decides each domain once, so a
  module loaded after it starts, as the Kernel Module Management
  operator loads it on Ubuntu or Debian nodes, leaves the domains plain
  the same way. `mxlfs.moduleWaitSeconds`, off by default, holds the
  agent until the kernel lists `mxlfs` in `/proc/filesystems`, for at
  most that many seconds, after which the agent starts and falls back
  as before. The gateway, the exporter and CSI consumers wait for the
  agent, so they start up to that much later on a node whose module
  never loads. A module loaded at boot needs no wait.
- Routable inter-node networking on whatever interface the
  libfabric endpoints bind to. The gateway runs `hostNetwork`, so
  the address it publishes in the mirror's target descriptor is
  the node's own IP.
- Time synchronised across nodes via NTP, or PTP for tight media
  timing. `mxl-k8s` does not configure clocks; missing sync leaves
  inconsistent timestamps in grain metadata.
- Optional: RDMA hardware, kernel modules, and `/dev/infiniband`
  if you plan to use the `verbs` provider, or EFA hardware for
  `efa`. The host setup for those lives in
  [`docs/RDMA.md`](./RDMA.md).

## Install the control plane

The control plane (operator, agent, gateway, CRDs, RBAC) is one
Helm chart published as an OCI artefact:

<!-- x-release-please-start-version -->
```sh
helm install mxl oci://ghcr.io/qvest-digital/mxl-k8s/charts/mxl-k8s \
  --version 1.1.0-rc.81 \
  --namespace mxl-system --create-namespace
```
<!-- x-release-please-end -->

That installs:

- the `mxl-operator` Deployment (cluster-scoped reconciler);
- the `mxl-domain-agent` and `mxl-fabrics-gateway` DaemonSets,
  one Pod per node;
- the CRDs (`MxlFlow`, `MxlReceiver`, `MxlFlowMirror`,
  `MxlFlowMirrorTarget`, `MxlFlowRedundancySet`, `MxlDomain`,
  `MxlNode`, `MxlNodeCapabilities`);
- ClusterRoles and ClusterRoleBindings for the above;
- one `MxlDomain` per entry in `domains` (by default `default`, in
  the `domain` directory the agent and gateway watch).

### MXL domain identity

Every `MxlDomain` carries an id, a lowercase UUID. The agent writes it
into `domain_def.json` at the root of the domain directory on every
node it selects, which is where BCP-007-03 has a media function read
the identity it publishes as `mxl_domain_id`. The id is the same on
every node: mxl-k8s mirrors a flow to whichever node opens it, so the
per-node directories behave as one store.

```sh
kubectl get mxldomains
kubectl get mxldomain default -o jsonpath='{.spec.id}'
```

The chart keeps the id of an existing object and generates one on
first install; pin it in `domains[].id` where it has to be known ahead
of time. Neither the id nor the directory can be changed afterwards.

The agent gives every domain directory, and the mxlfs mounted on it,
mode 0777: every function on the node creates its flows there under
its own uid and can remove or rename any other. `agent.flags.domainMode:
"1777"` adds the sticky bit, so a flow can be removed or renamed only by
its owner, by the directory's owner or by a process with `CAP_FOWNER`.
The agent creates and mounts the domain as uid 0, so a process running
as uid 0 owns the directory and is not restricted by the sticky bit:
1777 protects flows only from writers that do not run as root.

The gateway gives each flow it creates in a domain, a placeholder or a
mirrored copy, to the uid that owns the flow on its origin node, with
the modes libmxl uses. A producer of that uid that comes to a node
holding such a copy opens it and takes it over; one of another uid fails
to open it with "Permission denied". The agent publishes the uid in the
Origin's `status.locations[].ownerUID`.

See [`charts/mxl-k8s/README.md`](../charts/mxl-k8s/README.md) for the
full values reference, override examples (RDMA, private registry,
IRSA), and the FluxCD `HelmRelease` snippet.

A FluxCD-driven cluster points an `OCI`-typed `HelmRepository` at the
same URL.

## Integrating a producer

A producer is any media function whose `libmxl` FlowWriter writes
flows into `/run/mxl/domain`. The pod manifest needs:

- A container that links `libmxl` (directly or through `go-mxl`).
- A `hostPath` volume mount of `/run/mxl/domain` so the
  container's libmxl sees the same tmpfs as the node's agent and
  gateway.
- `IPC_LOCK` and `SYS_RESOURCE` in `securityContext.capabilities.
  add`.

Minimal manifest:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: my-producer
  namespace: my-namespace
spec:
  containers:
    - name: producer
      image: registry.example.com/my-producer:1.2.3
      args: ["--domain", "/run/mxl/domain", "--flow-def", "/etc/flow.json"]
      securityContext:
        capabilities:
          add: ["IPC_LOCK", "SYS_RESOURCE"]
      volumeMounts:
        - name: mxl-domain
          mountPath: /run/mxl/domain
  volumes:
    - name: mxl-domain
      hostPath:
        path: /run/mxl/domain
        type: DirectoryOrCreate
```

No producer-side CR is required. Once `libmxl` creates the flow
directory, the node's agent observes it via `fanotify` and publishes
an `MxlFlow` resource that names the flow's UUID and origin node.

## Integrating a consumer

A consumer is any media function whose `libmxl` FlowReader reads a
flow from `/run/mxl/domain`. mxl-k8s offers two integration paths.

### Declarative `MxlReceiver`

Apply an `MxlReceiver` alongside the consumer pod. The operator
turns it into one `MxlFlowMirror` per distinct target node; the
gateway pair sets up the libmxl-fabrics transport; the flow appears
locally before the consumer pod starts reading.

If another `MxlReceiver` already targets the same flow on the same
node, the existing `MxlFlowMirror` is shared and this receiver is
appended to the mirror's `metadata.ownerReferences`. Deleting one
receiver removes its owner ref; the operator tears the mirror down
only when the last owner ref is gone. `kubectl describe
mxlflowmirror <name>` lists the current owners.

```yaml
apiVersion: mxl.qvest-digital.com/v1alpha1
kind: MxlReceiver
metadata:
  name: my-receiver
  namespace: my-namespace
spec:
  flowID: "5fbec3b1-1b0f-417d-9059-8b94a47197ed"
  provider: tcp
  podRef:
    name: my-consumer
    namespace: my-namespace
```

Use `podSelector` instead of `podRef` to bind a receiver to every
pod matching a label inside the namespace.

The consumer pod itself needs a `hostPath` mount of
`/run/mxl/domain` and the `IPC_LOCK` + `SYS_RESOURCE` capabilities,
the same shape as the producer pod above.

### On-demand intent (LD_PRELOAD shim)

If the consumer should open the flow lazily, without an
`MxlReceiver` applied ahead of time, inject the
`libmxl-intent.so` LD_PRELOAD shim into the consumer pod. The
shim intercepts `openat`, `open`, `access`, `stat`, and `lstat`
for any path under `/run/mxl/domain/<flowID>.mxl-flow/` (libmxl
probes the directory and the access file before flow_def.json),
blocks on the agent's UDS until the mirror has materialised, and
then lets the call complete.

The agent writes the shim it carries to
`/run/mxl/libmxl-intent.so` on every start. The consumer mounts
that file a second time, on its own path and as a `hostPath` of
type `File`, and preloads it from there:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: my-consumer
  namespace: my-namespace
spec:
  containers:
    - name: consumer
      image: registry.example.com/my-consumer:1.2.3
      env:
        - name: LD_PRELOAD
          value: /run/mxl-shim/libmxl-intent.so
      securityContext:
        capabilities:
          add: ["IPC_LOCK", "SYS_RESOURCE"]
      volumeMounts:
        - name: mxl-run
          mountPath: /run/mxl
        - name: mxl-shim
          mountPath: /run/mxl-shim/libmxl-intent.so
          readOnly: true
  volumes:
    - name: mxl-run
      hostPath:
        path: /run/mxl
        type: DirectoryOrCreate
    - name: mxl-shim
      hostPath:
        path: /run/mxl/libmxl-intent.so
        type: File
```

The `mxl-run` mount targets `/run/mxl` rather than just
`/run/mxl/domain` so the domain directory and the agent's
`/run/mxl/agent.sock` are both visible inside the pod, even if the
socket is created after the pod schedules. A shim call that finds
no socket fails the open, which the consumer retries, so that one
is self-healing.

The second mount is not decoration, and `type: File` is the whole
point of it. `/run` is tmpfs on most node images, so a reboot or a
node replacement loses the shim and the agent DaemonSet races
every workload pod on that node to write it back. The loader only
*warns* about an `LD_PRELOAD` object it cannot open:

```
ERROR: ld.so: object '/run/mxl/libmxl-intent.so' from LD_PRELOAD
cannot be preloaded (cannot open shared object file): ignored.
```

A pod that wins that race therefore starts with no interception at
all and stays that way for as long as it runs: it reads the flows
that are already local on its node and reports FLOW_NOT_FOUND for
every other one, raising no intent, with nothing after that first
line to connect the two. Declared as a `File`, the kubelet refuses
to start the container until the path is one, so the pod waits in
ContainerCreating with a `FailedMount` event naming it and comes
up with interception intact once the agent has landed.

Preloading straight out of the `/run/mxl` mount is what the older
examples did. It works right up until a node reboots.

`agent.flags.shimPath` moves the drop or, set empty, turns it off.

#### Shim from the carrier image

The `shim` image carries the same `libmxl-intent.so` at
`/opt/mxl-intent/libmxl-intent.so` and nothing else. A consumer
that pins a shim version of its own, independent of the agent the
cluster runs, copies it out of an `initContainer` instead:

```yaml
spec:
  initContainers:
    - name: install-intent-shim
      image: ghcr.io/qvest-digital/mxl-k8s/shim:v1.1.0-rc.81 # x-release-please-version
      volumeMounts:
        - name: intent-shim
          mountPath: /shared
  containers:
    - name: consumer
      image: registry.example.com/my-consumer:1.2.3
      env:
        - name: LD_PRELOAD
          value: /opt/mxl-intent/libmxl-intent.so
      securityContext:
        capabilities:
          add: ["IPC_LOCK", "SYS_RESOURCE"]
      volumeMounts:
        - name: mxl-run
          mountPath: /run/mxl
        - name: intent-shim
          mountPath: /opt/mxl-intent
          readOnly: true
  volumes:
    - name: mxl-run
      hostPath:
        path: /run/mxl
        type: DirectoryOrCreate
    - name: intent-shim
      emptyDir: {}
```

Both deliver the same library and behave identically at runtime.

### Which path to use

The declarative path keeps the cluster's intent visible: anyone
can `kubectl get mxlreceiver` and see which pods want which flows.
The intent path keeps the consumer's container manifest fully
self-contained at the cost of hiding intent inside the pod's
runtime. Both paths converge on the same `MxlFlowMirror` because
the receiver reconciler and the agent's intent dispatcher use the
identical name derivation, so the two paths cannot create
duplicate mirrors.

### Discovering the flow UUID

Today the consumer must know the producer's flow UUID at startup,
typically baked into the consumer's configuration. A cluster-wide
flow listing UX (kubectl plugin, printer columns) is on the near
roadmap (see below).

## Picking a transport provider

`MxlReceiver.spec.provider` (and `MxlFlowMirror.spec.provider`)
selects the libmxl-fabrics provider for the cross-node transfer:

- `tcp`: plain TCP. Default-exercised; works on any normal node
  IP. No special host setup.
- `verbs`: Linux verbs / `librdmacm` / RoCE / InfiniBand. Needs
  RDMA hardware, kernel modules, and `/dev/infiniband`. See
  [`docs/RDMA.md`](./RDMA.md).
- `efa`: AWS Elastic Fabric Adapter. Host setup and the
  instance-type requirement (EFA support alone is not enough)
  are documented in [`docs/RDMA.md`](./RDMA.md).
- `shm`: host-local shared memory. Used between gateway endpoints
  that share a node.
- `auto`: let libmxl-fabrics pick a provider at runtime.

Routine CI moves media over `tcp` only. `verbs` is tested
intensively on-prem, outside CI. Treat `efa` as developer-only until
it has been tested.

## See also

- [Root README](../README.md): project scope and the DMF coverage
  map.
- [`ROADMAP.md`](../ROADMAP.md): current / next / future features.
- [`docs/architecture/`](./architecture/): runtime walkthrough of
  the operator, agent, gateway, and shim.
- [`docs/BUILD.md`](./BUILD.md): local-build prerequisites and the
  cgo lane for `gateway`.
- [`docs/RDMA.md`](./RDMA.md): host setup for the `verbs` and
  `efa` providers.
- [`docs/KIND.md`](./KIND.md): KIND demo walkthrough.
