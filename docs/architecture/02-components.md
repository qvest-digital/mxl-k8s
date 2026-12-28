# Components

mxl-k8s ships four runtime artefacts plus one wire-contract package.
Each owns a specific slice of state and watches a specific set of CRDs.
This page steps through them in turn -- one focused diagram per
component, showing the workflow rather than a labelled rectangle.

## CRD ownership at a glance

| CRD | Scope | Spec written by | Status written by | Watched by |
| --- | --- | --- | --- | --- |
| `MxlReceiver` | Namespaced | user | operator | operator |
| `MxlFlowMirror` | Namespaced | operator (declarative) or agent (intent), then operator (source node) | gateway (both sides), operator (`Claimed`, `Sourceable`) | operator, gateway (target + source), agent |
| `MxlFlow` | Cluster | agent (on first appearance) | agent (`locations`), operator (everything else) | operator, gateway (source side), agent |
| `Lease` (coordination.k8s.io, `mxl-system`) | Namespaced | agent | agent | operator, agent |
| `MxlDomain` | Cluster (per domain) | user or chart (`domains`) | agent (its node's `nodes[]` entry), operator (`Materialised`) | operator, agent |
| `MxlNode` | Cluster (per node) | type `Node`: operator only (one per Node, owned by it), enforced by a ValidatingAdmissionPolicy; satellite types (`SatelliteHost`, `SatelliteCluster`, named `st-...`): user | type `Node`: operator (`Ready`, `lastSeen` from the Node) | operator, agent, gateway |
| `MxlNodeCapabilities` | Cluster (per-node) | gateway | gateway | operator (observe), gateway |

The RBAC verbs that encode this table live in
`+kubebuilder:rbac` markers next to each reconciler -- most
authoritatively
[`operator/internal/receiver/controller.go`](../../operator/internal/receiver/controller.go)
and
[`gateway/internal/mirror/target.go`](../../gateway/internal/mirror/target.go).

## Operator

`operator/cmd/mxl-operator` -- single Deployment, cluster-scoped,
leader-elected (`LeaderElectionID:
"mxl-operator.mxl.qvest-digital.com"`,
[`main.go:56`](../../operator/cmd/mxl-operator/main.go)).
One controller-runtime Manager hosts six reconcilers. `receiver`
translates consumer intent into mirrors and is the one the diagram
follows; `flow`, `mirror` and `leasegc` own the lifecycle of what it
produces; `domain` and `nodecaps` observe.

![Operator: receiver.Reconciler reconcile workflow](./diagrams/02-operator.drawio.svg)

Two correctness details worth flagging while looking at the diagram:

- The `Watches(MxlFlowMirror)` arm maps mirror events back to
  receivers by `spec.flowID`. Without it, the receiver would not
  notice a bound mirror being deleted (manual cleanup, collection)
  until the 10-hour cache resync.
- `mirrorNameForReceiver` derives the same name from the same inputs
  as `MirrorName` in `agent/internal/intent`. This is what makes the
  declarative path (operator) and the on-demand path (agent) converge
  on a single `MxlFlowMirror` per (flow, target node) instead of
  racing each other.

### Lifecycle and collection

Every object the platform derives is collected by asking what
justifies it, and the answer is kept on the object as a condition
whose `lastTransitionTime` is the grace period's clock.

The grace covers one case only: a source the flow may yet republish.

A claim names its claimant -- this receiver, this pod UID -- so the
claimant being gone is unambiguous, and an unclaimed mirror is deleted
without the grace period: at once for a receiver, after a 30s handover
window for a requestor pod. A reader replaced on the same node opens
the mirrored copy that is already there, so it never asks for the
mirror and is never recorded as its requestor; the agent on the target
node, sweeping every 10s and, on mxlfs, 0.2s after a copy is
opened, names a pod whose processes still map the
flow as the new `spec.requestor` inside that window. A reader that
opens the copy as the window ends can still lose the mirror. On mxlfs
the gateway then turns the copy back into a placeholder and keeps its
ring, and the agent asks for a new on-demand mirror for a pod still
mapping it, so the reader sees a gap of one to two seconds, longer
while the old mirror is still terminating, and goes on without opening
the flow again. Both rest on that agent: if it is down
while a reader is replaced, the mirror is collected under the new
reader and stays gone until the flow is opened again. That
verdict is
confirmed against the apiserver rather than
the informer cache first, so it cannot race a pod created a moment
ago. A node that has left the cluster is equally unambiguous at either
end of a mirror: nothing will publish on it again and no gateway will
open a writer there, and node departure is already the one signal the
platform treats as terminal -- it is what separates a departed node
from a drained one. A node has left once neither its `MxlNode` nor a
Node of its name exists. Only a flow that names no origin while its nodes
are still present waits, because a producer that is restarting looks
exactly like that until it republishes. A flow whose id an
`MxlFlowRedundancySet` names as its output does not: on mxlfs, where
a set is merged, the agents neither publish nor claim an Origin of
that id, so no producer republishes it. Holding it
there rather than in the operator's memory is what makes the grace
survive an operator restart, which would otherwise reset the timer on
every object at once on every rollout. `--gc-grace-period` (default
5m) has to outlast a producer pod rolling over.

- **`MxlFlowMirror`** is justified by a claim and by a source, and
  needs both. `Claimed` reads True while an owner reference names a
  live `MxlReceiver` or `spec.requestor` names a live pod -- the two
  ways a mirror is asked for, both written onto the object by the
  side that asked. `Sourceable` reads True while the target node
  exists and the flow names an Origin whose Lease is being renewed.
  Losing the claim collects at once, or after the handover window
  for a requestor pod, as does either node leaving the cluster, or a
  redundancy set taking over the flow's id; only an origin that has
  not republished waits out `--gc-grace-period`. Neither the creator
  labels nor `status.phase` is consulted: a label can be edited off
  an object, and the phase says whether grains are moving, which is
  a different question from whether anyone wants them to. The same
  controller repoints `spec.sourceNode` when the flow's origin moves,
  so a mirror does not spend its life addressing a node the flow has
  left.
- **`MxlFlow`** is justified by a live copy. `Live` reads True while
  some Origin location holds a renewed Lease, or some surviving
  mirror references the flow. A `Ready` location does not count on
  its own: it is written by the node holding a mirror's target copy
  and cleared only once that node's agent notices the directory go,
  so counting it meant the flow cited the copy and the mirror cited
  the flow, and neither was ever collected.
- **`Lease`** is collected once it is expired *and* either the node
  holding it or the flow it names is gone. Both halves are required:
  an expired Lease whose node is still there belongs to an agent that
  will renew or release it, and a fresh Lease whose flow is missing
  belongs to one that is about to republish it.

The agent's half of the contract is not to publish a location for a
copy nothing writes to. A flow directory outlives its writer by up to
one domain sweep, so before publishing one the agent asks libmxl's own
question -- whether an exclusive lock can be taken on the flow's `data`
file, which an attached writer holds shared. No writer means the
location is `Stale` and the Lease is released. A writer plus a mirror
naming this node as its target means `Ready`; a writer and no mirror
means `Origin`. Once the directory is gone the agent removes its
location, so a node a flow does not list holds no copy of it.

## Gateway

`gateway/cmd/mxl-fabrics-gateway` -- DaemonSet, `hostNetwork: true`.
A single controller-runtime Manager hosts three concurrent
activities, sharing one libmxl + libmxl-fabrics handle pair:

![Gateway: process structure](./diagrams/02-gateway-internals.drawio.svg)

The two reconcilers are filtered on `spec.targetNode` and
`spec.sourceNode` respectively. They operate on disjoint mirror sets
(one mirror has exactly one of each), and they own their own
finalizers -- so libmxl + libfabric handles get torn down before the
CR disappears, regardless of which side the gateway is acting on.

The target-side lifecycle is worth its own diagram because the
recovery path is non-obvious: a fatal `ReadGrain` error rebuilds the
fabric side *without* closing the `mxl.Writer`, so consumer pods'
`FlowReader` handles stay valid across the recovery. A live target
follows a repoint ahead of the `Ready` fast path: a new
`spec.sourceNode` only relabels its counters, a new `spec.provider`
takes the same rebuild for the new provider and republishes
`TargetInfo`.

Each side's progress timestamp -- the last committed grain on the
target, the last completed transfer on the source -- goes to a
heartbeat Lease per mirror side in `mxl-system`, beside the Origin
Leases, renewed every
five seconds while grains move. The mirror's status changes only with
its phase or a progress reason. The target's stuck-handshake watchdog
and its `Ready` fast path read the heartbeats.

![Gateway: TargetReconciler state, including recovery](./diagrams/02-gateway-lifecycle.drawio.svg)

Three transitions in particular are easy to miss:

- **Pod restart** lands in `Materializing` again, not `Ready` -- the
  in-memory `targetEntry` map is empty after restart, the fast-path
  declines, and the slow path reopens the writer. This also rotates
  the descriptor: a new `MxlFlowMirrorTarget` and
  `status.targetInfoHash`, which the source side picks up through its
  watches on both.
- **A target that will not open** counts consecutive failures in
  `status.targetAttemptCount` and leaves `Materializing` for
  `Degraded` past `maxTargetOpenAttempts`
  ([`target.go`](../../gateway/internal/mirror/target.go)):
  `Materializing` is the state a consumer waits through, so a mirror
  parked there reads as one about to go `Ready`. When the target's
  own writer would not open, that threshold also reclaims the flow
  directory -- a gateway restart part-way through materialising a
  target leaves a grain ring shorter than the flow header declares,
  and libmxl fails every later open of that path. A directory this
  node is the flow's `Origin` for is never removed, and on mxlfs,
  where the gateway sees every process's locks, neither is one
  another process on the node holds a writer on: either means a
  local producer has taken it over.
- **A process on the node writing the flow**, on mxlfs, makes the
  target stand down instead of failing: `Degraded` with reason
  `LocalWriter`, no attempt counted, no writer opened and the
  directory left alone, retried every few seconds. The agent
  publishes the node as `Origin` once a writer on the flow resolves
  to a pod that is not mxl-k8s's own, and the operator then deletes
  the mirror.
- **Fatal `ReadGrain`** triggers `recoverFromFatalError`
  ([`target.go`](../../gateway/internal/mirror/target.go)),
  which closes only the fabric triple
  (`Regions`/`Target`/`Info`). The `mxl.Writer` is intentionally
  retained -- the on-disk flow definition and any consumer
  `FlowReader` handles point at it.

The choice of `ReadGrainNonBlocking` over the blocking variant is
explained alongside the data-plane sequence in
[03-node-anatomy](./03-node-anatomy.md#end-to-end-a-grain-in-flight);
the short version is that Go's SIGURG-based preemption interacts
badly with libfabric's `util_wait.c` EINTR handling on release
builds.

## Agent

`agent/cmd/mxl-domain-agent` -- DaemonSet. Two concurrent workflows
share a controller-runtime `client.Client` but are otherwise
independent -- fanotify can run with the intent socket disabled (set
`--intent-socket-path=""`) and vice versa.

![Agent: passive observation + active intent paths](./diagrams/02-agent.drawio.svg)

The active intent path's `ensureMirror`
([`dispatcher.go:157`](../../agent/internal/intent/dispatcher.go)) is
the second producer of `MxlFlowMirror` resources (the first being
the operator). The two paths converge on a single CR per
(flow, target node) because `MirrorName` is the same algorithm.
The difference visible in the API is the `spec.requestor` field:
intent-path mirrors carry the requesting Pod's `name`/`namespace`/
`uid`, declarative-path mirrors leave it nil. When that pod stops
mapping the flow and another pod on the node still maps it, the agent
moves `spec.requestor` and the `requestor-pod-uid` label to that pod
([`handover.go`](../../agent/internal/intent/handover.go)). A pod in
the mirror's namespace is preferred; failing one, a reader in another
namespace is named, and the mirror then counts against that pod's
`intentMirrorsPerPod` as one it had asked for.

`waitReady`
([`dispatcher.go:203`](../../agent/internal/intent/dispatcher.go))
polls the mirror's status with a default 5-second cap; if the
gateway's target side doesn't reach `phase=Ready` within that
window, the agent's UDS reply is `{"ok":false,"error":"context
deadline exceeded"}` and the shim propagates `ENOENT` to the
caller. The consumer pod's libmxl then retries the open on its own
schedule.

## Shim

`shim/libmxl-intent.c` -- a tiny LD_PRELOAD library. No CRD access,
no Kubernetes client, no daemon -- it speaks only to the local
agent's UDS.

![Shim: ENOENT decision flow](./diagrams/02-shim.drawio.svg)

The narrowness of the path test is deliberate: the shim is loaded
into every process the consumer pod runs, including the dynamic
linker's own probes for libc / libpthread / locale files / config
under `/etc`. `is_flow_path` is a pure string check (no syscall),
so the cost on the hot path for every unrelated call is a handful
of memcmps.

Five libc entry points carry the hook: `openat`, `open`, `access`,
`stat`, and `lstat`. libmxl uses `access` and `stat` to probe the
`.mxl-flow` directory and the access file before it ever calls
`open` for `flow_def.json`, so hooking `openat` alone would leave
the first probe returning ENOENT and `mxlCreateFlowReader` would
report `FLOW_NOT_FOUND` without the shim having a chance to wake
the agent.

The decision to use LD_PRELOAD rather than a kernel-level mechanism
is forced by what libmxl exposes:

- libmxl has no "flow not present" callback hook on the FlowReader
  side -- it just returns `FLOW_NOT_FOUND`.
- fanotify `FAN_OPEN_PERM` would let us intercept `open` syscalls
  with a permission decision, but the kernel only consults
  permission events for paths that resolve to an inode. An `openat`
  that's about to return `ENOENT` never fires the event.
- Intercepting libc symbols in userspace, scoped to paths under
  `<id>.mxl-flow`, is the simplest place where the shim can both
  see the attempted call *and* re-issue it after the agent has
  materialised the file.

Two things deliver the library into a consumer pod. The agent carries
a build of it and writes that copy to `/run/mxl/libmxl-intent.so` on
every start
([`shiminstall.Install`](../../agent/internal/shiminstall/install.go)),
which puts the shim in the mount a consumer already needs for the
socket and keeps it in lockstep with the agent answering there. The
carrier image (`docker/shim.Dockerfile`) holds the same `.so` for a
consumer that copies it out of an initContainer instead, which is how
one pins a shim version independent of the agent. `docs/USAGE.md`
carries the pod spec for each.

## End-to-end: applying an `MxlReceiver`

The per-component workflows above describe what each process does in
isolation. This sequence shows how they line up in time when a user
applies an `MxlReceiver` and a cross-node mirror reaches `Ready`.
The intent-driven path (LD_PRELOAD shim -> agent UDS) joins at step
5 -- the agent and the operator's reconciler use the same
deterministic `MirrorName`, so the on-demand path and the
declarative path converge on a single `MxlFlowMirror`.

![End-to-end: applying an MxlReceiver](./diagrams/02-control-plane-sequence.drawio.svg)

The eight steps in order:

1. **Producer pod starts on Node A.** libmxl creates
   `<flowID>.mxl-flow/{flow_def.json,data,grains/}` under
   `/run/mxl/domain`. mxl-k8s does not observe this directly.
2. **Node-A agent's fanotify watcher fires** for the new directory
   entry. `flowpublisher.PublishAppeared` reads `flow_def.json`,
   creates the cluster-scoped `MxlFlow` if absent, and patches
   `status.locations` to record `{nodeName: nodeA, phase: Origin}`.
   `Origin` vs `Ready` is decided by whether an `MxlFlowMirror`
   already names this node as `target`: producer-side directories
   get `Origin`, mirror-target directories get `Ready` so
   `resolveSourceNode` keeps pointing at the real writer. On mxlfs a
   producer among the directory's writers makes it `Origin` either
   way.
3. **User applies an `MxlReceiver`.** Spec carries `flowID` plus
   exactly one of `podSelector` / `podRef`.
4. **Operator's `receiver.Reconciler` wakes** on the watch event,
   resolves target pods, dedupes them by node, and looks up the
   origin from `MxlFlow.status.locations[Origin]`. If either side
   isn't ready, it sets `phase=Pending` with a 10s requeue and
   exits.
5. **Operator creates one `MxlFlowMirror` per distinct target
   node.** Mirrors where `target == sourceNode` are skipped -- the
   writer's own node already has the flow.
6. **Target-node gateway's `TargetReconciler` wakes** on the
   `MxlFlowMirror` event and walks the libmxl-fabrics handshake:
   `mxl.Instance.NewWriter` -> `fabrics.RegionsForFlowWriter` ->
   `fabrics.Instance.NewTarget` -> `Target.Setup` ->
   `TargetInfo.MarshalString`. It writes the descriptor into the
   mirror's `MxlFlowMirrorTarget`, then its hash into
   `status.targetInfoHash` and `phase=Ready`, then starts the
   progress goroutine.
7. **Source-node gateway's `SourceReconciler` wakes** on the
   mirror's status update -- it has `Watches(MxlFlowMirror)` *and*
   `Watches(MxlFlow)`. It opens `mxl.Instance.NewReader`, shared by
   the mirrors of the flow, then for this mirror
   `fabrics.Instance.NewInitiator` -> `Initiator.Setup` ->
   `ParseTargetInfo` -> `AddTarget`, and spawns the mirror's
   transfer goroutine.
8. **Operator's `receiver.Reconciler` wakes** on the mirror's
   status update via its `Watches(MxlFlowMirror)` and patches
   `MxlReceiver.status` with `boundMirror` and `phase=Bound`.

Failure modes:

- **No origin location for the requested flow.** Receiver sits in
  `phase=Pending` with reason `"MxlFlow not yet known or no Origin
  location"`. Common during startup races; the receiver reconciles
  again every 10s and on every `MxlFlow` change.
- **No scheduled pods match the selector.** Same `phase=Pending`
  with a different reason. The receiver reconciler does not watch
  Pods, so it relies on the periodic requeue.
- **Target gateway crashes between status update and progress
  goroutine start.** On restart, the fast-path's "live in-memory
  entry" requirement fails; the reconciler reopens and rotates the
  descriptor. The source side picks up the new
  `status.targetInfoHash` and `MxlFlowMirrorTarget` via its watches.
- **libfabric peer drops mid-stream.** Target's `ReadGrain` returns
  a non-recoverable error; the progress goroutine exits and
  `recoverFromFatalError` rebuilds the fabric side while keeping
  the local `mxl.Writer` alive so consumer `FlowReader` handles
  remain valid.
