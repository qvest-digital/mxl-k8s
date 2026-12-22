# Local KIND demo

`make kind-up` brings up a self-contained mxl-k8s deployment on
your laptop and runs an end-to-end TCP flow across two worker
nodes. This page is the longer version of that two-word
instruction: what each step does and what to look at if the
demo gets stuck.

## What runs

`make kind-up` installs the [`charts/mxl-k8s`](../charts/mxl-k8s/)
Helm chart (operator Deployment, agent and gateway DaemonSets,
the CRDs, RBAC) into the cluster and applies a thin demo
overlay at [`examples/kind/demo/`](../examples/kind/demo/) on
top. The overlay references the writer/receiver/reader manifests
in [`examples/tcp-demo/`](../examples/tcp-demo/) directly, so the
demo workload definitions live in one place. `examples/tcp-demo/`
itself is also a self-contained vanilla-kustomize stack you can
apply without Helm if you prefer; `make kind-up` does not apply
it as a bundle.

The demo workload is:

- A writer pod (`mxl-tcp-demo-writer`) producing a 1080p29.97
  v210 video flow at the wall-clock grain rate, using go-mxl's
  `write-grain` example binary.
- A reader pod (`mxl-tcp-demo-reader`) consuming the same
  flow id, using go-mxl's `read-grain` example. The reader's
  `podAntiAffinity` forces it onto the other worker node so the
  cross-node mirror is actually exercised.
- An `MxlReceiver` pointing the reader at the writer's flow,
  with `provider: tcp`.

## What `make kind-up` does

The script in [`hack/kind-up.sh`](../hack/kind-up.sh) is
idempotent and re-runnable:

1. Builds the five component images locally
   (`operator`, `agent`, `gateway`, `shim`, `demo-tools`)
   under `ghcr.io/qvest-digital/mxl-k8s/<component>:dev`. The
   chart's image references resolve to the same tags, so no
   rename or manifest rewrite is needed. Docker's layer cache
   keeps subsequent runs fast.
2. Creates a three-node KIND cluster (control plane plus two
   workers) using
   [`hack/kind-config.yaml`](../hack/kind-config.yaml) if one is
   not already running.
3. Loads the images into every node so the `imagePullPolicy:
   IfNotPresent` references resolve without pulling from a
   registry.
4. Installs the chart with
   `helm upgrade --install mxl-k8s charts/mxl-k8s -n mxl-system
   --create-namespace -f examples/kind/values.yaml --set
   operator.image.tag=<TAG> --set agent.image.tag=<TAG> --set
   gateway.image.tag=<TAG>`. Helm 3 installs the chart's
   `crds/` directory on first install automatically; no separate
   `kubectl apply` pass.
5. Waits for the CRDs to reach `Established` before
   applying any custom resources; without that gate the demo
   overlay can fail discovery on its own CRs.
6. Applies the demo overlay at `examples/kind/demo/`, which
   pulls the writer / receiver / reader manifests from
   `examples/tcp-demo/` via kustomize's load-restrictor escape
   hatch (the overlay lives in a sibling directory).
7. On re-runs against an existing cluster, forces a rollout
   restart on `deploy/mxl-k8s-operator`, `ds/mxl-k8s-agent`, and
   `ds/mxl-k8s-gateway` so any newly-rebuilt `:dev` image takes
   effect.
8. Waits for the resulting `MxlFlowMirror` to reach `Ready`.

When it returns, the writer is producing and the reader is
consuming.

## What to expect

```sh
kubectl --context kind-mxl-k8s-demo -n mxl-system get pods
```

Steady state looks like:

```
NAME                            READY   STATUS    RESTARTS
mxl-k8s-agent-...               1/1     Running   0
mxl-k8s-agent-...               1/1     Running   0
mxl-k8s-gateway-...             1/1     Running   0
mxl-k8s-gateway-...             1/1     Running   0
mxl-k8s-operator-...            1/1     Running   0
mxl-tcp-demo-reader             1/1     Running   0
mxl-tcp-demo-writer             1/1     Running   0
```

The LD_PRELOAD shim blocks the reader's first libmxl probe until
the agent has the mirror materialised, so the reader reaches
`Running` without a CrashLoop.

```sh
kubectl --context kind-mxl-k8s-demo -n mxl-system logs pod/mxl-tcp-demo-reader
```

prints one line per grain:

```
idx=53318102095 size=5529600 slices=1080/1080 flags=0x0 invalid=false
idx=53318102096 size=5529600 slices=1080/1080 flags=0x0 invalid=false
...
```

`size=5529600` is the 1920x1080 v210 payload, `slices=1080/1080`
means every slice arrived, `invalid=false` means the grain
header committed cleanly. At 30000/1001 fps that is roughly
1.33 Gbps of payload going across the docker bridge between the
two worker containers.

## Inspecting the data plane

```sh
make kind-status
```

dumps every CR's state plus the pods. The interesting bits are
`MxlFlow.status.locations` (which node hosts the origin, which
nodes host mirrors) and `MxlFlowMirror.status.phase` (`Ready`
when the gateway has the fabric handles open and is transferring).

## Cleanup

```sh
make kind-down
```

tears the cluster down. Image layers stay in your local
container-runtime cache; the next `make kind-up` reuses them.

## Cluster name

`make kind-up` looks at the `KIND_CLUSTER` env var (default
`mxl-k8s-demo`) so you can keep multiple parallel clusters if
needed. The status / down targets read the same variable.

## Container runtime

Both Docker and Podman are supported. The default is Docker;
select Podman with `CONTAINER_RUNTIME=podman`, which must be
passed to every `kind-*` target you invoke:

```sh
make kind-up     CONTAINER_RUNTIME=podman
make kind-status CONTAINER_RUNTIME=podman
make kind-down   CONTAINER_RUNTIME=podman
```

With Podman the machine must be rootful and have enough memory
for a three-node cluster; `kind-up.sh` checks this and prints
the fix command if either condition isn't met.

## Image source (`BUILD`)

`make kind-up` builds the five component images locally by default
and `kind load`s them into the cluster. This is `BUILD=local` (or
`BUILD` unset). Local builds use the same
`ghcr.io/qvest-digital/mxl-k8s/<component>:dev` reference shape as
CI publishes, so the chart's `image.tag: dev` resolves to the
kind-loaded image without any rewrite.

To skip the local build and use a CI-published image instead, pass
the image tag:

```sh
make kind-up BUILD=sha-abc1234
```

A release tag does not work here: releases do not publish the
`demo-tools` image.

`kind-up.sh` resolves every component to
`ghcr.io/qvest-digital/mxl-k8s/<component>:<BUILD>`, pulls it,
loads it into KIND, and passes
`--set operator.image.tag=<BUILD> --set agent.image.tag=<BUILD>
--set gateway.image.tag=<BUILD>` to the `helm upgrade` invocation.
The `shim` and `demo-tools` images are aliased to `:dev` after
load because the demo workload manifests pin those tags.
Override the registry prefix with `IMAGE_REGISTRY=<prefix>` if
needed.

Empty or otherwise invalid `BUILD` values exit non-zero before
any side effects:

```
ERROR: BUILD must be 'local' or a non-empty image tag
```

## mxlfs domains (`MXLFS`)

`MXLFS=1 make kind-up` installs the chart with `mxlfs.enabled=true` and
`agent.csi.enabled=true`, so the agent on every node mounts an mxlfs on
the domain directories, and applies the demo from
[`examples/kind/demo-mxlfs/`](../examples/kind/demo-mxlfs/), whose pods
take the domain through the agent's CSI volume. KIND
nodes are containers on the host kernel, so the
[mxlfs](https://github.com/danielclasen/mxlfs) module has to be loaded
on the host; `kind-up.sh` stops before the chart install when the
nodes' kernel lists no mxlfs in `/proc/filesystems`. Bring the cluster
up from scratch (`make kind-down` first): a domain directory that
already holds flows is left a plain directory.

On such a cluster every case runs against mxlfs domains, and case
`90-mxlfs-node-domains` covers what only mxlfs does: the mounts and the
agent's ready marker, a mirror requested by a consumer that carries no
shim and has no `MxlReceiver`, and an `MxlFlowRedundancySet` read
through the loss of its local member. On a cluster without mxlfs the
case passes without asserting anything. The `kind-integration` job
runs on GitHub-hosted runners, which have no mxlfs module, so there
the case is skipped; it runs where a developer or a self-hosted runner
has the module loaded:

```sh
MXLFS=1 make kind-up
make kind-test
```

`MXLFS_NUMA=flow` beside `MXLFS=1` also sets
`mxlfs.numa.placement.mode=flow` and `mxlfs.numa.metrics.enabled=true`.
Case `91-mxlfs-numa-placement` then asserts that the demo's mirrored
ring is held on its source node, that the gateway's first acquire found
it on the NICs' node or moved it there, and that a gateway restart takes
the holds again; with a module that lacks the NUMA ioctls it asserts the
mirror is Ready and the domain counted unsupported. A KIND host's nodes
share the host's NUMA nodes, so moving a ring between two of them is not
covered. Without flow placement the case passes without asserting
anything.

## Integration suite

`make kind-test` runs the bash suite under
[`test/integration/kind/`](../test/integration/kind/) against an
already-running cluster. Cases assert the CRDs reach
`Established`, the operator and the agent / gateway DaemonSets
finish rolling out, `/healthz` and `/readyz` on each probe port
answer `200`, every `MxlFlowMirror` reaches `phase=Ready` with a
target descriptor whose hash `status.targetInfoHash` carries and a
heartbeat Lease per side, and the reader pod's `idx=` log
lines actually advance over a sample window (catches the "Ready
but no grains flowing" failure mode).

```sh
make kind-up
make kind-test
make kind-down
```

The same suite drives the `kind-integration` GitHub Actions job in
`.github/workflows/images.yml`. On a same-repo pull request it runs
when the diff rebuilds any image, and when the diff changes what the
cluster runs without rebuilding one -- the chart, the CRDs, the RBAC,
the demo manifests, the harness. It runs twice, with two fabric
interfaces per node (`FABRIC_PORTS=2`, the `make kind-up` default) and
with one bound to the pod IP (`FABRIC_PORTS=1`, the chart's default).
Those two cases differ in what the cluster is built from:

- An image was rebuilt: the job pulls that build from GHCR at
  `BUILD=pr-<num>-<sha>`, with the components the diff did not touch
  retagged from `:dev` so every component resolves at one tag.
- Nothing was rebuilt: the job pulls `BUILD=dev`, which is main HEAD.
  The change under test is then the only thing that is not main.

It does not run for a diff that cannot change either -- markdown,
release-please's version bumps, a dependency bump no binary links --
nor on a push to main whose tree the pull request already took
through the suite. Attaching a `run-kind` label runs it regardless.

New assertions land as
`test/integration/kind/cases/<NN>-<name>.sh`; no runner changes
required. See the suite's [`README.md`](../test/integration/kind/README.md)
for the case-authoring conventions.
