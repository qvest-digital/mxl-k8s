package mirror

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"k8s.io/client-go/tools/record"

	"github.com/qvest-digital/go-mxl/fabrics"
	"github.com/qvest-digital/go-mxl/mxl"

	"github.com/qvest-digital/mxl-k8s/api/mxlfs"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/fabric"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/instance"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/numaplace"
)

// SourceFinalizerName is the finalizer the source-side reconciler
// adds so the initiator + transfer goroutine get torn down before
// the CR is removed from the API.
const SourceFinalizerName = "gateway.mxl.qvest-digital.com/source-side"

// sourceFieldOwner is the server-side-apply field manager owning the
// SourceProgress condition on MxlFlowMirror status. The target-side
// reconciler uses a different manager so the two never collide on
// the same conditions entry.
const sourceFieldOwner = "mxl-source-gateway"

// mirrorFlowIDIndex is the field-index key registered against
// MxlFlowMirror on spec.flowID. The Lease watch uses it to map a
// Lease event back to the matching MxlFlowMirrors without a cluster-
// wide scan. The string matches the operator's flowIDIndex on
// MxlReceiver verbatim so a cross-package audit can confirm both
// indexers point at the same logical key.
const mirrorFlowIDIndex = "spec.flowID"

// indexMirrorByFlow indexes a mirror under the MxlFlow object name of
// the flow it copies, which carries the domain, so a Lease or flow in
// one domain never wakes the mirrors of the same id in another.
func indexMirrorByFlow(obj client.Object) []string {
	m, ok := obj.(*mxlv1alpha1.MxlFlowMirror)
	if !ok || m.Spec.FlowID == "" {
		return nil
	}
	return []string{m.Ref().Name()}
}

// errAddTargetFailed wraps a libmxl-fabrics AddTarget failure so the
// reconciler can errors.Is detect it and engage bounded backoff
// without reopening the reader on every tick.
var errAddTargetFailed = errors.New("AddTarget failed")

// readerAgedOutMarker is the substring libmxl returns when
// a grain is read at an index the writer has already
// overwritten in the ring. Matched on Error() until go-mxl exposes
// a typed sentinel.
//
// TODO(go-mxl): swap to typed sentinel when wrapper exposes one.
const readerAgedOutMarker = "out of range (too late)"

// maxReaderRebuilds bounds the number of consecutive reader reopens
// the stall watchdog performs for one mirror. Past the cap the
// gateway keeps the entry in place and publishes
// ReasonReaderRebuildCapReached, so a flow whose producer is
// genuinely gone stops costing a reopen every stall window. The
// counter is cleared as soon as a grain transfers, so it counts
// consecutive failed reopens rather than lifetime ones.
const maxReaderRebuilds = 5

// writerAbsentRetry is how long a mirror waits before asking again
// whether its flow has a writer. A producer that comes back on the flow
// directory it left rotates no Origin and wakes nothing but the next
// Lease renewal, so this is how late its mirrors can start.
//
// Only a check that reads the lock table may run as often as
// writerAbsentRetryLocks: libmxl's own takes the writers' lock, see
// flowActive.
//
// shortcut: every waiting mirror reads the whole lock table itself, share
// one read between them once a node has many whose producer is gone.
const (
	writerAbsentRetry      = 30 * time.Second
	writerAbsentRetryLocks = time.Second
)

// ReasonReaderRebuildCapReached marks a mirror whose source-side
// reader stayed wedged across maxReaderRebuilds consecutive reopens.
// Distinct from ReasonReaderNotAdvancing and ReasonReaderAgedOut:
// those are the recoverable observations that spend the budget, this
// one says the gateway has stopped reopening the reader.
const ReasonReaderRebuildCapReached = "ReaderRebuildCapReached"

// SourceReconciler reconciles MxlFlowMirror resources from the
// sending side. See the package doc.
type SourceReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// APIReader is an uncached reader for the Node lookup that gates
	// orphaned-finalizer reaping. Nil falls back to Client.
	APIReader client.Reader

	// NodeName is the Kubernetes node this gateway runs on. Mirrors
	// with spec.sourceNode set to a different node are ignored.
	NodeName string

	// Selector narrows the interfaces a setup may bind to the fabric
	// this node is allowed to carry MXL traffic on. The capability
	// publisher applies the same one.
	Selector fabric.Selector

	// Recorders receives what each mirror's transfer loop observes. Nil
	// records nothing.
	Recorders Recorders

	// Domains holds the long-lived mxl + fabrics instances, one per
	// MxlDomain a mirror reads from.
	Domains *instance.Set

	// PollInterval is how long a mirror's transfer loop waits after a
	// read or post that failed, and the shortest wait of an audio loop
	// for its next batch. Defaults to 2ms, and to half a transfer batch
	// for a continuous flow.
	PollInterval time.Duration

	// FlushInterval is how often the per-mirror status flusher
	// checks the sourceEntry trackers and publishes SourceProgress
	// when the observed state has transitioned. Defaults to 1s.
	FlushInterval time.Duration

	// Recorder publishes mirror-level events for the source side. Nil
	// records nothing.
	Recorder record.EventRecorder

	// ReaderStallAfter is how long a reader may report an unchanged
	// head index, having never transferred a grain, before
	// SourceProgress reports ReaderNotAdvancing. Defaults to
	// defaultReaderStallAfter.
	ReaderStallAfter time.Duration

	// Placer holds each flow's ring on an mxlfs domain from before its
	// first initiator is set up until its last one closes, and moves it
	// to the NIC's NUMA node first. Nil places nothing.
	Placer *numaplace.Placer

	opener initiatorOpener

	// rebuildFn is the seam the reader-stall watchdog uses to spawn
	// its reopen. Production leaves it nil and the flusher invokes
	// rebuildWedgedReader directly; tests inject a recorder so they
	// can assert the watchdog fired without driving a real libmxl
	// reader. Mirrors the target reconciler's recoverFn.
	rebuildFn func(key types.NamespacedName)

	// nowFn is the clock the AddTarget wait is measured against.
	// Production leaves it nil.
	nowFn func() time.Time

	// writerLiveFn answers whether a flow still has a live writer.
	// SetupWithManager binds it to flowActive. Nil disables the check,
	// which leaves the previous reopen-and-hope behaviour and is what
	// tests wire when the question is not what they are exercising.
	writerLiveFn func(ref mxlv1alpha1.FlowRef) (bool, error)

	// published is the SourceProgress condition last written per mirror.
	published publishedConditions

	mu sync.Mutex
	// sources holds the per-mirror half, keyed by MxlFlowMirror;
	// shared holds what the mirrors of one flow on one provider have in
	// common.
	sources map[types.NamespacedName]*sourceEntry
	shared  map[sourceKey]*sharedSource
	// readers counts what has a flow open in libmxl, see acquireReader.
	readers  map[mxlv1alpha1.FlowRef]*flowReaders
	attempts attemptTable[sourceAddInputs]
	// redials holds, per mirror, the consecutive re-adds of a target its
	// loop gave up and the earliest the next one may run. Cleared
	// once a transfer to the target completes or the mirror's TargetInfo
	// changes.
	redials map[types.NamespacedName]redial

	// redialEvents brings a mirror whose loop gave its target up, or
	// whose shared source was torn down, back through the workqueue, so
	// the re-add runs on the controller's worker for that key and never
	// beside it. SetupWithManager sets it.
	redialEvents chan event.GenericEvent
	// rebuilds counts consecutive reader reopens per shared source. It
	// outlives the sharedSource the watchdog tears down, so the budget
	// survives the reopen it is bounding, and it is per shared source so
	// a flow mirrored to N nodes does not get N budgets.
	rebuilds map[sourceKey]uint32
}

// sourceKey identifies one shared source. A flow is its id within its
// domain, and the same id in two domains is two flows. The provider is
// part of the key, so a mirror whose provider changes leaves its source
// and is set up again from scratch.
type sourceKey struct {
	domain   string
	flowID   string
	provider fabrics.Provider
}

func (k sourceKey) ref() mxlv1alpha1.FlowRef {
	return mxlv1alpha1.FlowRef{Domain: k.domain, ID: k.flowID}
}

// sharedSource is what the mirrors of one flow on one provider have in
// common: the flow's configuration, read once, and the set of mirrors,
// which a reader rebuild or an origin rotation tears down together.
// Each mirror opens its own reader and initiator, as every libmxl-fabrics
// demo runs one reader and one initiator per transfer loop, so neither
// a target that stops completing nor a reader blocked in a read holds
// up another mirror. libmxl backs the readers of one flow with one
// mapping of its ring, see acquireReader.
type sharedSource struct {
	key sourceKey

	// openSteps is how long the libmxl calls that opened this source
	// took, logged with the first target added to it.
	openSteps openSteps

	handles *instance.Handles
	cfg     mxl.FlowConfig

	// continuous is set for an audio flow, whose indices count samples
	// rather than grains. maxBatch is the longest run the reader hands
	// out; the samples one transfer carries depend on the target, see
	// sampleTiming.
	continuous bool
	maxBatch   uint64

	// sliceBatch is the slices of a video grain one transfer adds, the
	// flow's maxSyncBatchSizeHint; zero sends the grain whole.
	sliceBatch uint16

	// interval is the time one grain or sample covers; a transfer that
	// takes longer than the grains or samples it carries counts as late.
	// poll is how often a loop with nothing to send probes the head,
	// zero for a continuous flow's default.
	interval, poll time.Duration

	// reader keeps the ring cfg was read from open while the source is in
	// r.shared, so libmxl hands every mirror's link the same ring; see
	// acquireReader. Nil on a source the opener opened none for.
	reader *mxl.Reader

	// producerFrom is where a continuous flow's transfer loops start at
	// the earliest; see producerStart. Zero when the ring had no samples.
	producerFrom atomic.Uint64

	// mirrors is the attached set, written under the reconciler's mutex.
	mirrors map[types.NamespacedName]*sourceEntry
	// attaching counts the mirrors being attached to it, under the same
	// mutex. The source stays while there are any.
	attaching int

	// openedAt is the wall-clock time this FlowReader was opened, and
	// lastObservedOriginAt the MxlFlow status.locations entry's
	// AppearedAt timestamp for r.NodeName at that moment. A subsequent
	// reconcile that sees a newer timestamp tears the reader down and
	// reopens it so the gateway tails the freshly rebound writer, unless
	// the reader is on that writer's ring already; keptFor is the newest
	// timestamp it was kept for. lastObservedOriginAt may be
	// nil (the location carried no AppearedAt at open time); see
	// originRotated for how that case is handled.
	openedAt time.Time
	// openedOnRing is whether libmxl took the ring for the current one
	// right after the open. It compares inodes, and one that never matched
	// says nothing about a later ring.
	openedOnRing         bool
	lastObservedOriginAt atomic.Pointer[time.Time]
	keptFor              atomic.Pointer[time.Time]

	// rebuilding is set by the reader-stall watchdog before it hands
	// the source to the reopen goroutine, so a second flusher tick --
	// this mirror's or any other attached mirror's -- cannot spawn a
	// competing rebuild for the same reader.
	rebuilding atomic.Bool
}

// sourceLink is one mirror's reader and initiator, the target added to
// it and the loop transferring to it.
type sourceLink struct {
	reader    *mxl.Reader
	initiator *fabrics.Initiator
	info      *fabrics.TargetInfo
	progress  ProgressFunc
	cancel    context.CancelFunc
	done      chan struct{}
	// release ends this link's count on its flow's ring placement, after
	// the initiator is closed. Nil when nothing was placed.
	release func()
	// evicted is set by the loop before it closes done, when the
	// initiator reported it holds the target no more.
	evicted atomic.Bool
}

// removesTarget reports whether detach removes the link's target from
// its initiator: not once the initiator evicted it.
func (l *sourceLink) removesTarget() bool {
	return l.initiator != nil && l.info != nil && !l.evicted.Load()
}

// linkTracker is the tracker a link's loop reports to: the mirror's
// entry, and the link for an evicted target.
type linkTracker struct {
	*sourceEntry
	link *sourceLink
}

func (t linkTracker) recordTargetEvicted() { t.link.evicted.Store(true) }

// stop cancels the loop and waits for it to return. Idempotent.
func (l *sourceLink) stop() {
	if l.cancel != nil {
		l.cancel()
	}
	if l.done != nil {
		<-l.done
	}
}

// sourceEntry is one MxlFlowMirror's source half: its link and the
// counters its transfer loop writes and its status flusher and the
// throughput collector read.
type sourceEntry struct {
	// key is this entry's MxlFlowMirror. A teardown that starts from
	// the shared source needs it to find its way back to r.sources.
	key types.NamespacedName

	// wantInterface is the address the mirror's placement names on
	// this node, empty for an unplaced mirror, and boundInterface the
	// one its initiator was set up on.
	wantInterface, boundInterface string

	// shared is the (flow, provider) source this mirror reads from.
	shared *sharedSource

	// link is this mirror's initiator, target and transfer loop. Set
	// once attach returns, before the entry is published.
	link *sourceLink

	// targetSyncHint is the sync hint the target published with
	// infoStr, which bounds a sample batch; 0 when it published none.
	targetSyncHint uint32

	// infoStr is the serialized TargetInfo the target was added with.
	// We keep it so a later reconcile can detect that the target has
	// rotated its info (e.g. the target-side gateway pod restarted and
	// re-opened the FlowWriter) and re-add it against the fresh address
	// before the source's writes keep getting refused.
	infoStr string
	// infoHash is mxlv1alpha1.TargetInfoHash(infoStr), compared with
	// the hash the mirror publishes.
	infoHash string

	// rec is the mirror's source recorder, set before attach and kept
	// across its links.
	rec SourceRecorder

	// peerNode labels this mirror's byte counter, and is what keeps the
	// label set unique when one node mirrors the same flow to several
	// targets. Immutable for the life of the entry, so the collector
	// reads it without the entry's atomics.
	peerNode string

	// progress counts the transfers MakeProgress reported complete,
	// late the ones of them that took longer than their deadline, and
	// lost the ones outstanding when the target was given up.
	// lastSentAt is when progress last grew and lastCompleted the index
	// that transfer ended at.
	progress      atomic.Uint64
	late          atomic.Uint64
	lost          atomic.Uint64
	lastSentAt    atomic.Pointer[time.Time]
	lastCompleted atomic.Uint64

	// dropped is set once the loop gave the target up. Reconcile
	// replaces an entry that carries it. redialQueued is set once the
	// event asking for that reconcile was accepted.
	dropped      atomic.Bool
	redialQueued atomic.Bool

	// bytes counts payload of completed transfers, read by the
	// throughput collector at scrape time.
	bytes atomic.Uint64

	// skipped counts samples the transfer loop advanced past without
	// sending. It is not the same as loss on the wire: the target's head
	// still moves over them, so each one is a hole its ring fills with
	// whatever it already held. Zero is the only healthy value.
	skipped atomic.Uint64

	// resyncGrains and agedOutGrains count the grains the transfer loop
	// passed over without offering, by unsentReason.
	resyncGrains  atomic.Uint64
	agedOutGrains atomic.Uint64

	// agedOutAt records the wall-clock of the most recent
	// reader-aged-out skip the transfer loop has had to perform.
	// Used by the flusher to publish SourceProgress with reason
	// ReaderAgedOut on the transition, and read against lastSentAt to
	// tell a reader that skipped and caught up from one still outside
	// the ring.
	agedOutAt atomic.Pointer[time.Time]

	// lastHead and headAdvancedAt carry the loop's head observations.
	lastHead       atomic.Uint64
	headAdvancedAt atomic.Pointer[time.Time]

	// addTargetAttempts mirrors r.attempts for this key into the
	// flusher's view. lastError records the most recent reconcile
	// error message for the same purpose.
	addTargetAttempts atomic.Uint32
	lastError         atomic.Pointer[string]
	// postError is the last post the initiator rejected for good.
	postError atomic.Pointer[string]

	// openedAt is the wall-clock time this mirror's target was added.
	// Read-only after construction, set before the entry is published
	// into r.sources under r.mu -- safe to read from Reconcile without
	// its own synchronization, same as infoStr.
	openedAt time.Time

	// flusherCancel stops the per-mirror status flusher; flusherDone
	// is closed when it returns.
	flusherCancel context.CancelFunc
	flusherDone   chan struct{}
}

// sourceKey reports the shared source this mirror transfers through.
func (e *sourceEntry) sourceKey() sourceKey {
	if e.shared == nil {
		return sourceKey{}
	}
	return e.shared.key
}

func (e *sourceEntry) flowID() string { return e.sourceKey().flowID }

func (e *sourceEntry) flowRef() mxlv1alpha1.FlowRef { return e.sourceKey().ref() }

func (e *sourceEntry) provider() fabrics.Provider { return e.sourceKey().provider }

// attach adds e to the attached set. Callers hold the reconciler mutex.
func (s *sharedSource) attach(e *sourceEntry) {
	if s.mirrors == nil {
		s.mirrors = make(map[types.NamespacedName]*sourceEntry)
	}
	s.mirrors[e.key] = e
}

// detach drops key from the attached set and reports whether the set
// is now empty, which is the only point at which the reader may be
// closed. Callers hold the reconciler mutex.
func (s *sharedSource) detach(key types.NamespacedName) bool {
	delete(s.mirrors, key)
	return len(s.mirrors) == 0
}

// detachAll empties the attached set and returns what was in it, so a
// caller tearing the whole source down can stop each mirror's flusher
// and link. Callers hold the reconciler mutex.
func (s *sharedSource) detachAll() []*sourceEntry {
	out := make([]*sourceEntry, 0, len(s.mirrors))
	for _, e := range s.mirrors {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b *sourceEntry) int {
		return cmp.Or(
			cmp.Compare(a.key.Namespace, b.key.Namespace),
			cmp.Compare(a.key.Name, b.key.Name),
		)
	})
	s.mirrors = nil
	return out
}

// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowmirrors,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowmirrors/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflowmirrors/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlflows,verbs=get;list;watch

// reapOrphanedFinalizer drops SourceFinalizerName from a deleting
// mirror whose spec.sourceNode names a Node that no longer exists.
// Every other branch is gated on spec.sourceNode naming this node
// and the gateway is a DaemonSet, so the pod that would run the
// teardown died with the node and nothing else owns the finalizer.
// Node existence is the guard against racing a live owner; once the
// Node is gone so is the reader state the finalizer protected.
func (r *SourceReconciler) reapOrphanedFinalizer(ctx context.Context, mirror *mxlv1alpha1.MxlFlowMirror) (ctrl.Result, error) {
	if mirror.DeletionTimestamp.IsZero() ||
		!controllerutil.ContainsFinalizer(mirror, SourceFinalizerName) {
		return ctrl.Result{}, nil
	}

	gone, err := nodeGone(ctx, r.nodeReader(), mirror.Spec.SourceNode)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("look up source node %s: %w", mirror.Spec.SourceNode, err)
	}
	if !gone {
		return ctrl.Result{RequeueAfter: orphanRecheckInterval}, nil
	}
	deleteHeartbeat(ctx, r.Client, client.ObjectKeyFromObject(mirror), mxlv1alpha1.MirrorSideSource)

	controllerutil.RemoveFinalizer(mirror, SourceFinalizerName)
	if err := r.Update(ctx, mirror); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		if apierrors.IsConflict(err) {
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, fmt.Errorf("remove orphaned source finalizer: %w", err)
	}
	log.FromContext(ctx).Info("reaped orphaned source-side finalizer",
		"mxlflowmirror", client.ObjectKeyFromObject(mirror),
		"sourceNode", mirror.Spec.SourceNode)
	return ctrl.Result{}, nil
}

// nodeReader prefers the uncached APIReader SetupWithManager binds.
func (r *SourceReconciler) nodeReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get

// Reconcile drives one MxlFlowMirror through its source-side
// lifecycle.
func (r *SourceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx).WithValues("mxlflowmirror", req.NamespacedName)
	sw := newStopwatch()
	started := sw.last

	var mirror mxlv1alpha1.MxlFlowMirror
	if err := r.Get(ctx, req.NamespacedName, &mirror); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if mirror.Spec.SourceNode != r.NodeName {
		// spec.sourceNode used to name this node and was mutated to
		// another; the in-memory sources map keeps an initiator open
		// against a producer-less .mxl-flow until the pod is bounced.
		// closeEntry is a no-op when the key holds nothing. A re-add run
		// this node counted is no business of the node the source moved
		// to, and would hold a later return here to its backoff.
		r.closeEntry(req.NamespacedName)
		r.clearRedials(req.NamespacedName)
		r.retire(req.NamespacedName)
		return r.reapOrphanedFinalizer(ctx, &mirror)
	}

	if !mirror.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&mirror, SourceFinalizerName) {
			return ctrl.Result{}, nil
		}
		r.closeEntry(req.NamespacedName)
		r.clearRedials(req.NamespacedName)
		r.retire(req.NamespacedName)
		deleteHeartbeat(ctx, r.Client, req.NamespacedName, mxlv1alpha1.MirrorSideSource)
		controllerutil.RemoveFinalizer(&mirror, SourceFinalizerName)
		if err := r.Update(ctx, &mirror); err != nil {
			// The other side's gateway removed its finalizer first and
			// the object went with it: the teardown is complete.
			if apierrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			if apierrors.IsConflict(err) {
				return ctrl.Result{Requeue: true}, nil
			}
			return ctrl.Result{}, fmt.Errorf("remove finalizer: %w", err)
		}
		l.Info("torn down source-side mirror")
		return ctrl.Result{}, nil
	}

	// Concurrent reconcilers (target-side gateway, agent intent
	// dispatcher) routinely race us on the same MxlFlowMirror;
	// surface the conflict as a benign requeue instead of a
	// stacktraced Reconciler error.
	if !controllerutil.ContainsFinalizer(&mirror, SourceFinalizerName) {
		controllerutil.AddFinalizer(&mirror, SourceFinalizerName)
		if err := r.Update(ctx, &mirror); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{Requeue: true}, nil
			}
			return ctrl.Result{}, fmt.Errorf("add finalizer: %w", err)
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// Wait for the target side to publish its descriptor. The hash in
	// the status, or the MxlFlowMirrorTarget landing in the cache,
	// triggers another reconcile.
	info, published, err := r.targetDescriptor(ctx, &mirror)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !published {
		return ctrl.Result{}, nil
	}

	// originAt is the MxlFlow's most recent AppearedAt timestamp
	// for the Origin location on this node. It is read once here so
	// the rotation comparison below and the openShared handoff both
	// observe the same value, and a later rotation is detected
	// even if the MxlFlow watch fires before status propagates.
	originAt := r.observedOriginAt(ctx, mirror.Ref())

	provider, err := providerForSetup(&mirror)
	if err != nil {
		// Never forward auto into libmxl-fabrics: surface the reason on
		// status and stop. The agent or operator patches spec.provider to
		// a concrete value, which wakes this reconciler through its watch.
		if perr := r.publishSourceProgress(ctx, req.NamespacedName, sourceProgressState{
			status:  metav1.ConditionFalse,
			reason:  mxlv1alpha1.ReasonProviderUnresolved,
			message: err.Error(),
		}); perr != nil {
			l.Error(perr, "publish ProviderUnresolved")
		}
		l.Info("refusing source setup: mirror provider is unresolved", "error", err.Error())
		return ctrl.Result{}, nil
	}

	// Resolved before the fast path rather than after it, because the
	// provider is half the identity of the shared source this mirror
	// belongs to.
	skey := sourceKey{domain: mirror.Spec.Domain, flowID: mirror.Spec.FlowID, provider: provider}

	r.mu.Lock()
	existing := r.sources[req.NamespacedName]
	r.mu.Unlock()
	sw.lap("lookup")

	// spec.provider rotated under a running mirror. An initiator is set
	// up against one provider's interface and cannot serve another, so
	// this mirror leaves the source it was sharing and joins the one
	// for its new provider.
	if existing != nil && existing.sourceKey() != skey {
		l.Info("mirror provider rotated, moving to a fresh initiator")
		r.closeEntry(req.NamespacedName)
		existing = nil
	}
	// The placement named another interface than the one the initiator
	// is bound to: placed after an unplaced setup, or placed again
	// because the bound one went away. An initiator's endpoint is bound
	// once, so the mirror moves to a fresh one.
	want := placedInterface(mirror.Spec.Placement, false)
	if existing != nil && want != "" && !fabric.SameAddress(existing.boundInterface, want) {
		l.Info("mirror placement moved, moving to a fresh initiator",
			"from", existing.boundInterface, "to", want)
		r.closeEntry(req.NamespacedName)
		existing = nil
	}

	r.mu.Lock()
	shared := r.shared[skey]
	r.mu.Unlock()

	// The MxlFlow Origin location for this node has rotated since the
	// FlowReader was opened (the writer-side agent re-registered the
	// flow, typically after a pod restart). Tear down + reopen so the
	// reader tails the fresh writer instead of holding a handle on a
	// now-invalid ring.
	//
	// Judged against the shared source rather than against this
	// mirror's entry: the other mirrors' readers were opened before the
	// rotation and would otherwise stay on the dead ring.
	//
	// A producer's ring is there before the agent has published its
	// origin, so the readers can be on it already, and are then kept.
	// lastObservedOriginAt stays: a timestamp has whole seconds, so the
	// next ring's can be the same. One opened after its origin was
	// published has that timestamp already, and only libmxl can tell a
	// ring that replaced its own within the second.
	reopen := false
	if shared != nil && originAt != nil {
		if originRotated(shared.lastObservedOriginAt.Load(), originAt, shared.openedAt) {
			reopen = !shared.keepFor(*originAt)
		} else {
			reopen = shared.onReplacedRing()
		}
	}
	if reopen {
		l.Info("flow origin rotated, reopening reader", "originAt", originAt)
		for _, k := range r.closeSharedSource(shared) {
			if k != req.NamespacedName {
				r.reopenEvicted(ctx, k)
			}
		}
		existing = nil
	}
	// Its own stage: an origin rotation stops every mirror of the flow,
	// which is not this mirror's re-add.
	sw.lap("originReopen")

	if existing != nil && existing.servesDescriptorOf(&mirror) && existing.dropped.Load() {
		// The loop gave this target up; only adding it again resumes
		// the mirror. The same TargetInfo is added again with a backoff
		// of its own, because it may name a target that is gone until
		// the mirror publishes its successor.
		wait, attempt := r.takeRedial(req.NamespacedName)
		if wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
		l.Info("transfer loop gave the target up; adding it again", "attempt", attempt)
		r.closeEntry(req.NamespacedName)
		existing = nil
	}
	if existing != nil {
		if existing.servesDescriptorOf(&mirror) {
			return ctrl.Result{}, nil
		}
		r.clearRedials(req.NamespacedName)
		// TargetInfo rotated under us (typically: target gateway
		// restarted and rebuilt the writer on a fresh ephemeral
		// port). This mirror's link is replaced by one against the new
		// address; the other mirrors of the flow are not touched. The
		// target side also lands here after recoverFromFatalError
		// republishes status.targetInfoHash via SSA on its Ready
		// transition -- the hash comparison above is the source
		// initiator's only wake-up signal for that rotation, so do
		// not add a spec-only predicate to the MxlFlowMirror watch or
		// recovery wakes will be silently dropped.
		l.Info("target info rotated, re-adding target")
		r.closeEntry(req.NamespacedName)
	}
	sw.lap("close")

	// Seed the in-memory AddTarget attempts counter from the persisted
	// status.attemptCount so a gateway pod restart does not reset the
	// backoff for a target that has been unreachable across the bounce.
	// Only the counter is restored: the next attempt fires immediately
	// rather than waiting out a remembered backoff window, which keeps
	// the design's "one free retry on restart" budget intact.
	inputs := sourceAddInputs{targetInfo: info, provider: provider}
	r.mu.Lock()
	r.attempts.seed(req.NamespacedName, uint32(mirror.Status.AttemptCount))
	remaining, gated := r.attempts.wait(req.NamespacedName, inputs, r.now())
	r.mu.Unlock()
	// Publishing SourceProgress is what wakes this reconciler through
	// its own watch, so a gated pass writes nothing.
	if gated {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	// No reader is opened on a flow nothing writes. Without this the
	// release the flusher performs is undone within the second:
	// publishing SourceWriterGone wakes this reconciler through its own
	// watch, which opens a fresh reader and pins the flow directory
	// again. The condition is written once and the requeue carries the
	// retry, because a producer that re-attaches to a directory that
	// was never collected rotates nothing and fires no watch.
	sw.skip()
	if r.writerGone(mirror.Ref()) {
		if !sourceProgressReads(&mirror, mxlv1alpha1.ReasonSourceWriterGone) {
			if err := r.publishSourceProgress(ctx, req.NamespacedName, sourceProgressState{
				status:  metav1.ConditionFalse,
				reason:  mxlv1alpha1.ReasonSourceWriterGone,
				message: "flow has no live writer; leaving the source reader closed so the flow can be reclaimed",
			}); err != nil {
				l.Error(err, "publish SourceWriterGone")
			}
			l.Info("flow has no live writer; not opening a source reader",
				"flowID", mirror.Spec.FlowID)
		}
		return ctrl.Result{RequeueAfter: r.writerRetry()}, nil
	}

	// Reuses the source the fast path looked up when it is still
	// live, and opens one when this is the flow's first mirror or the
	// origin rotation above tore the previous one down.
	sw.lap("liveCheck")
	if err := r.acquireReader(ctx, skey.ref()); err != nil {
		return ctrl.Result{}, err
	}
	sw.lap("drain")
	shared, opened, err := r.openShared(skey, originAt)
	if err != nil {
		r.releaseReader(skey.ref())
		if errors.Is(err, errFlowDraining) {
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, fmt.Errorf("open reader: %w", err)
	}
	sw.lap("open")
	if opened {
		sw.stages = append(sw.stages, "openReader", shared.openSteps.reader.String())
	}

	entry := &sourceEntry{
		key:      req.NamespacedName,
		shared:   shared,
		infoStr:  info,
		infoHash: mxlv1alpha1.TargetInfoHash(info),
		peerNode: mirror.Spec.TargetNode,
		// wantInterface is read by attach.
		wantInterface: want,
		// Published with the descriptor's hash, so it describes the
		// same target.
		targetSyncHint: uint32(mirror.Status.TargetMaxSyncBatchSizeHint),
		openedAt:       time.Now(),
	}
	// Carry the source's heartbeat onto the fresh entry: a rebuilt
	// entry has no transfers of its own, and the flusher renews the
	// Lease only from the entry's lastSentAt, so without this the
	// target's stuck-handshake watchdog would read a source that had
	// been sending as one that never did until the next transfer.
	if t := heartbeatAt(ctx, r.Client, &mirror, mxlv1alpha1.MirrorSideSource); t != nil {
		entry.lastSentAt.Store(t)
	}

	if r.Recorders != nil {
		span := shared.interval
		if shared.continuous {
			_, span, _ = shared.sampleTiming(entry.targetSyncHint)
		}
		entry.rec = r.Recorders.Source(req.NamespacedName, shared.key.flowID, shared.cfg, span)
	}

	link, err := r.opener.attach(shared, info, entry)
	sw.lap("attach")
	if err != nil {
		r.mu.Lock()
		shared.attaching--
		r.mu.Unlock()
		r.releaseIfUnused(shared)
		r.releaseReader(skey.ref())
		if errors.Is(err, errAddTargetFailed) {
			return r.handleAddTargetFailure(ctx, req.NamespacedName, inputs, err)
		}
		return ctrl.Result{}, fmt.Errorf("add target: %w", err)
	}
	entry.link = link

	r.mu.Lock()
	shared.attaching--
	if dup := r.sources[req.NamespacedName]; dup != nil {
		// Another pass attached this mirror first. One that read an
		// older TargetInfo leaves an entry the flusher publishes nothing
		// for, so the mirror is looked at again rather than left on it.
		stale := !dup.servesDescriptorOf(&mirror)
		r.mu.Unlock()
		r.detachLink(entry)
		r.releaseIfUnused(shared)
		if stale {
			return ctrl.Result{Requeue: true}, nil
		}
		return ctrl.Result{}, nil
	}
	// The source was dropped while this mirror was being attached to it.
	// Nothing would reopen a mirror left on it, as the checks above judge
	// the source in r.shared.
	if r.shared[skey] != shared {
		r.mu.Unlock()
		r.detachLink(entry)
		return ctrl.Result{Requeue: true}, nil
	}
	r.sources[req.NamespacedName] = entry
	shared.attach(entry)
	targets := len(shared.mirrors)
	delete(r.attempts, req.NamespacedName)
	// Before another mirror's rotation can find the entry and stop it.
	r.startFlusher(entry)
	r.mu.Unlock()

	l.Info("target added", append([]any{
		"flowID", mirror.Spec.FlowID,
		"targetNode", mirror.Spec.TargetNode,
		"provider", provider.String(),
		"interface", entry.boundInterface,
		"targets", targets,
		"took", time.Since(started).String()}, sw.stages...)...)
	return ctrl.Result{}, nil
}

// sourceConcurrentReconciles is how many mirrors the source side
// reconciles at once. Attaching one takes 60 to 250 ms on RDMA hardware,
// and a producer that comes back has every mirror of its flows attached
// again: one after another, the last of them misses the sum. The bound is
// about how much libmxl work runs beside the transfers.
const sourceConcurrentReconciles = 8

// openSteps is how long opening a shared source took, step by step.
type openSteps struct {
	reader time.Duration
}

// stopwatch records how long each stage of one Reconcile took, for the
// line that reports the target added. A re-add that takes seconds holds
// its worker for as long, and only the per-stage split says which libmxl
// call it was spent in.
type stopwatch struct {
	last   time.Time
	stages []any
}

func newStopwatch() *stopwatch { return &stopwatch{last: time.Now()} }

// lap records the time since the previous lap under name.
func (w *stopwatch) lap(name string) {
	now := time.Now()
	w.stages = append(w.stages, name, now.Sub(w.last).String())
	w.last = now
}

// skip restarts the clock without recording, for work no stage owns.
func (w *stopwatch) skip() { w.last = time.Now() }

// errFlowDraining is why openShared installs no source, see dropShared.
var errFlowDraining = errors.New("readers of the flow's previous source are still open")

// openShared returns the shared source for skey, opening one if this
// is the first mirror to want it, and counts the caller as attaching to
// it. The libmxl work happens outside the reconciler's mutex, so a
// concurrent opener can win the race; the loser closes what it built and
// takes the winner's source. And the flow's last source can be dropped
// meanwhile: what was opened may then be on the dropped one's ring, and
// a source installed now would keep the flow from draining.
func (r *SourceReconciler) openShared(skey sourceKey, originAt *time.Time) (s *sharedSource, opened bool, err error) {
	r.mu.Lock()
	if r.shared == nil {
		r.shared = make(map[sourceKey]*sharedSource)
	}
	if s = r.shared[skey]; s != nil {
		s.attaching++
		r.mu.Unlock()
		return s, false, nil
	}
	r.mu.Unlock()

	s, err = r.opener.open(skey)
	if err != nil {
		return nil, false, err
	}
	s.key = skey
	s.openedAt = time.Now()
	s.openedOnRing = s.onCurrentRing()
	if originAt != nil {
		t := *originAt
		s.lastObservedOriginAt.Store(&t)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if dup := r.shared[skey]; dup != nil {
		s.closeReader()
		dup.attaching++
		return dup, false, nil
	}
	if f := r.readers[skey.ref()]; f != nil && f.idle != nil {
		s.closeReader()
		return nil, false, errFlowDraining
	}
	s.attaching++
	r.shared[skey] = s
	return s, true, nil
}

// releaseIfUnused drops a shared source no mirror is on or being
// attached to, which
// the open path leaves behind whenever the attach that would have been
// its first fails, so the next attach reads the flow's configuration
// again.
func (r *SourceReconciler) releaseIfUnused(s *sharedSource) {
	r.mu.Lock()
	if len(s.mirrors) > 0 || s.attaching > 0 || r.shared[s.key] != s {
		r.mu.Unlock()
		return
	}
	r.dropShared(s)
	r.mu.Unlock()
}

// flowReaders counts the links on a flow, and the attaches that are to
// become one. idle is set while they drain and closed when none is left.
type flowReaders struct {
	open int
	idle chan struct{}
}

// acquireReader counts one more reader of a flow, for releaseReader to
// take back once it is closed. libmxl has one reader per flow in an
// instance and hands it to everyone who opens the flow until the last of
// them closes it, so a reader opened while one on a replaced ring is
// still open is on the replaced ring too. A flow no source is left of is
// therefore opened again only after all its readers are closed.
func (r *SourceReconciler) acquireReader(ctx context.Context, ref mxlv1alpha1.FlowRef) error {
	for {
		r.mu.Lock()
		if r.readers == nil {
			r.readers = make(map[mxlv1alpha1.FlowRef]*flowReaders)
		}
		f := r.readers[ref]
		if f == nil {
			f = &flowReaders{}
			r.readers[ref] = f
		}
		if f.idle == nil {
			f.open++
			r.mu.Unlock()
			return nil
		}
		idle := f.idle
		r.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *SourceReconciler) releaseReader(ref mxlv1alpha1.FlowRef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.readers[ref]
	if f == nil {
		return
	}
	if f.open--; f.open > 0 {
		return
	}
	delete(r.readers, ref)
	if f.idle != nil {
		close(f.idle)
	}
}

// dropShared removes s from r.shared. With the flow's last source gone,
// the readers still open are being closed, or belong to an attach that
// will find its source dropped or, without one yet, get none from
// openShared. Callers hold the reconciler mutex.
func (r *SourceReconciler) dropShared(s *sharedSource) {
	delete(r.shared, s.key)
	s.closeReader()
	for k := range r.shared {
		if k.ref() == s.key.ref() {
			return
		}
	}
	if f := r.readers[s.key.ref()]; f != nil && f.idle == nil {
		f.idle = make(chan struct{})
	}
}

// reopenEvicted queues a mirror whose shared source was torn down, so it
// is attached to a fresh one. Queued rather than left to a watch: the
// events that would wake it, origin Lease renewals and MxlFlow status
// writes, stop precisely when the producer is in trouble. And queued
// rather than reconciled here, so the mirrors of a flow are attached side
// by side, by as many workers as there are, and not in turn.
func (r *SourceReconciler) reopenEvicted(ctx context.Context, key types.NamespacedName) {
	select {
	case r.redialEvents <- mirrorEvent(key):
	case <-ctx.Done():
	}
}

// handleAddTargetFailure records the failed AddTarget attempt and
// returns a bounded-backoff RequeueAfter so the attach is not retried
// every controller-runtime tick while the target is unreachable.
func (r *SourceReconciler) handleAddTargetFailure(ctx context.Context, key types.NamespacedName, inputs sourceAddInputs, addErr error) (ctrl.Result, error) {
	r.mu.Lock()
	attempts, wait := r.attempts.fail(key, inputs, r.now(), backoffFor)
	r.mu.Unlock()

	msg := addErr.Error()
	if err := r.publishSourceProgress(ctx, key, sourceProgressState{
		status:   metav1.ConditionFalse,
		reason:   mxlv1alpha1.ReasonAddTargetFailed,
		message:  msg,
		attempts: attempts,
	}); err != nil {
		log.FromContext(ctx).Error(err, "publish SourceProgress")
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// now reports the current time through the reconciler's clock seam.
func (r *SourceReconciler) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

// sourceAddInputs is what an AddTarget attempt depends on. A rotated
// TargetInfo is a new attempt, not a retry of the one that failed.
type sourceAddInputs struct {
	targetInfo string
	provider   fabrics.Provider
}

// backoffFor returns 100ms * 2^(attempts-1) capped at 30s. The cap
// matches the controller-runtime default rate-limiter ceiling so a
// permanently unreachable target does not consume more than one
// reconcile per 30s.
func backoffFor(attempts uint32) time.Duration {
	if attempts == 0 {
		return 100 * time.Millisecond
	}
	const cap = 30 * time.Second
	d := 100 * time.Millisecond
	for i := uint32(1); i < attempts; i++ {
		d *= 2
		if d >= cap {
			return cap
		}
	}
	return d
}

// observedOriginAt returns the AppearedAt timestamp of the Origin
// location entry on r.NodeName for the given flow, or nil if the
// flow or location is missing.
//
// AppearedAt, not LastObserved: the agent refreshes the latter
// periodically to report liveness, so keying rotation on it would
// read every steady-state flow as a restarted producer once per
// refresh. AppearedAt moves only when a flow directory actually
// appears, which is the event this is trying to detect. Errors are logged but not fatal: a
// missing flow means the reconciler will wait for the MxlFlow watch
// to fire.
func (r *SourceReconciler) observedOriginAt(ctx context.Context, ref mxlv1alpha1.FlowRef) *time.Time {
	var flow mxlv1alpha1.MxlFlow
	if err := r.Get(ctx, types.NamespacedName{Name: ref.Name()}, &flow); err != nil {
		return nil
	}
	for _, loc := range flow.Status.Locations {
		if loc.NodeName != r.NodeName || loc.Phase != mxlv1alpha1.MxlFlowLocationOrigin {
			continue
		}
		if loc.AppearedAt == nil {
			return nil
		}
		t := loc.AppearedAt.Time
		return &t
	}
	return nil
}

// originRotated reports whether the freshly observed origin
// timestamp indicates the flow's writer has rotated since this
// reader was opened. A nil observation means "no data yet" and never
// counts as a rotation.
//
// A non-nil baseline is the common case: the reader was opened while
// the location already carried a LastObserved value, and any newer
// observation is a rotation.
//
// A nil baseline means the reader opened while the location carried
// no AppearedAt yet -- Stale, or an appearance whose status write
// had not landed (a status-update conflict, or a fanotify event that
// raced the watcher's startup). Treating that case as "never rotated"
// is wrong: lastObservedOriginAt is set once at open and never
// reassigned except by a rotation-triggered reopen, so a permanently
// false comparison leaves the reader unable to detect any future
// rotation for its entire lifetime -- exactly the failure mode that
// stranded a flow's mirror on a dead ring for two hours during a
// production incident. Falling back to openedAt instead means any
// origin observation landing after the reader opened counts as a
// rotation, which can trigger one avoidable reopen (the writer that
// created the pre-open observation might still be the live one) but
// never silently strands the reader.
func originRotated(baseline, observed *time.Time, openedAt time.Time) bool {
	if observed == nil {
		return false
	}
	if baseline != nil {
		return observed.After(*baseline)
	}
	// observed is sourced from MxlFlow.status.locations[].appearedAt,
	// a metav1.Time -- the Kubernetes API always truncates timestamps
	// to second precision on the round trip through the apiserver,
	// while openedAt is a full-precision local time.Time. Comparing
	// them directly is unsafe: openedAt almost always carries a
	// nonzero sub-second component, so a genuinely later observation
	// that floors to the same second still compares Before it,
	// spuriously reporting "not rotated". Truncate openedAt to the
	// same second-floor grain before comparing so both sides use
	// consistent precision; the cost is, at most, one extra reopen
	// for an observation that turns out to predate the current
	// reader by under a second, which is cheap next to silently
	// stranding the reader for its entire lifetime.
	return !observed.Before(openedAt.Truncate(time.Second))
}

func (s *sharedSource) closeReader() {
	if s.reader != nil {
		_ = s.reader.Close()
	}
}

// onCurrentRing reports whether the source's reader, and with it every
// link's, is on the ring now in the flow's directory. False whenever that
// is not certain: a reader left on a replaced ring stays there, one
// reopened needlessly costs a pause. libmxl compares the two when it is
// asked for an index the ring does not hold yet.
func (s *sharedSource) onCurrentRing() bool {
	return errors.Is(s.probeRing(), mxl.ErrOutOfRangeEarly)
}

// onReplacedRing reports whether the ring the source was opened on is no
// longer the one in the flow's directory. False for a flow whose directory
// is gone: its producer is, and there is nothing to reopen.
func (s *sharedSource) onReplacedRing() bool {
	return s.openedOnRing && errors.Is(s.probeRing(), mxl.ErrFlowInvalid)
}

// probeRing asks for an index no ring holds yet: ErrOutOfRangeEarly says
// that the reader's ring is the one in the flow's directory, and
// ErrFlowInvalid that it is not or that the directory holds none.
func (s *sharedSource) probeRing() error {
	if s.reader == nil {
		return errors.New("no reader")
	}
	if err := requireListed(s.handles.DomainPath(), s.key.flowID); err != nil {
		return err
	}
	var err error
	if s.continuous {
		_, err = s.reader.GetSamplesNonBlocking(math.MaxUint64, 1)
	} else {
		_, err = s.reader.GetGrainNonBlocking(math.MaxUint64)
	}
	return err
}

// keepFor reports whether the source stays as it is for a producer that
// appeared at originAt. That producer may have taken over the ring of one
// that died, whose samples a mirror attached later must not send.
func (s *sharedSource) keepFor(originAt time.Time) bool {
	if !s.onCurrentRing() {
		return false
	}
	if at := s.keptFor.Load(); s.continuous && (at == nil || !at.Equal(originAt)) {
		s.keptFor.Store(&originAt)
		s.producerFrom.Store(s.producerStart(s.reader))
	}
	return true
}

// readsLockTable reports whether the kernel's lock table shows this
// process the locks of producers in other pods. It leaves out holders in
// a PID namespace the reader cannot see, and the gateway runs in the
// host's only with mxlfs.
func (r *SourceReconciler) readsLockTable() bool { return r.Domains != nil && r.Domains.Mxlfs }

// writerRetry is the wait before asking again for an absent writer.
func (r *SourceReconciler) writerRetry() time.Duration {
	if r.readsLockTable() {
		return writerAbsentRetryLocks
	}
	return writerAbsentRetry
}

// flowActive reports whether a flow has a live writer: whether any
// process holds the lock every libmxl writer keeps on its flow. A flow
// the domain does not list has none and is not looked up: on mxlfs a
// lookup of a flow directory that is not there waits for it to appear.
//
// libmxl's mxlIsFlowActive takes that lock exclusively for a moment. A
// second check at that moment reads the first as a writer, and a producer
// opening the flow fails to. The lock table is read instead wherever it
// shows the producers.
func (r *SourceReconciler) flowActive(ref mxlv1alpha1.FlowRef) (bool, error) {
	handles, err := r.Domains.For(context.Background(), ref.Domain)
	if err != nil {
		return false, err
	}
	inst := handles.MXL()
	if inst == nil {
		return false, fmt.Errorf("mxl instance closed")
	}
	if err := requireListed(handles.DomainPath(), ref.ID); err != nil {
		return false, err
	}
	if r.readsLockTable() {
		n, err := flowWriters(filepath.Join(handles.DomainPath(), ref.ID+".mxl-flow", "data"))
		return n > 0, err
	}
	return isFlowActive(inst, ref.ID)
}

// requireListed returns mxl.ErrFlowNotFound, as libmxl does for a flow
// that is not there, when the domain does not list flow id, so libmxl
// is asked about a flow by name only once the listing has returned it.
func requireListed(domain, id string) error {
	listed, err := mxlfs.Listed(domain, id+".mxl-flow")
	if err != nil {
		return fmt.Errorf("list %s: %w", domain, err)
	}
	if !listed {
		return mxl.ErrFlowNotFound
	}
	return nil
}

// isFlowActive and newReader are libmxl's lookups of a flow by name;
// tests replace them.
var (
	isFlowActive = (*mxl.Instance).IsFlowActive
	newReader    = (*mxl.Instance).NewReader
)

// libmxlOpener is the production initiatorOpener. The fields are the
// subset of SourceReconciler state the open path reads.
type libmxlOpener struct {
	Domains      *instance.Set
	NodeName     string
	Selector     fabric.Selector
	PollInterval time.Duration
	Placer       *numaplace.Placer
}

func (o *libmxlOpener) open(key sourceKey) (*sharedSource, error) {
	handles, err := o.Domains.For(context.Background(), key.domain)
	if err != nil {
		return nil, err
	}
	mxlInst := handles.MXL()
	if mxlInst == nil {
		return nil, fmt.Errorf("mxl instance closed")
	}
	if handles.Fabrics() == nil {
		return nil, fmt.Errorf("fabrics instance closed")
	}

	start := time.Now()
	if err := requireListed(handles.DomainPath(), key.flowID); err != nil {
		return nil, fmt.Errorf("NewReader: %w", err)
	}
	reader, err := newReader(mxlInst, key.flowID)
	if err != nil {
		return nil, fmt.Errorf("NewReader: %w", err)
	}
	cfg, err := reader.Config()
	if err != nil {
		_ = reader.Close()
		return nil, fmt.Errorf("Reader.Config: %w", err)
	}
	s := &sharedSource{
		key:        key,
		reader:     reader,
		openSteps:  openSteps{reader: time.Since(start)},
		handles:    handles,
		cfg:        cfg,
		continuous: cfg.Common.Format == mxl.FormatAudio,
		interval:   grainInterval(cfg.Common.GrainRate),
		poll:       o.PollInterval,
	}

	if s.continuous {
		// maxBatch is the longest run the reader can hand out; the
		// whole readable window in one TransferSamples is rejected as
		// invalid argument.
		s.maxBatch, err = reader.GetMaxReadLengthSamples()
		if err != nil {
			_ = reader.Close()
			return nil, fmt.Errorf("GetMaxReadLengthSamples: %w", err)
		}
		s.producerFrom.Store(s.producerStart(reader))
	} else if hint := cfg.Common.MaxSyncBatchSizeHint; hint < uint32(mxl.GrainValidSlicesAll) {
		s.sliceBatch = uint16(hint)
	}
	if !s.continuous && s.poll <= 0 {
		s.poll = 2 * time.Millisecond
	}
	return s, nil
}

// attach opens a reader and an initiator for one mirror, adds its
// target and starts its transfer loop.
func (o *libmxlOpener) attach(s *sharedSource, targetInfoStr string, e *sourceEntry) (*sourceLink, error) {
	fabInst := s.handles.Fabrics()
	if fabInst == nil {
		return nil, fmt.Errorf("fabrics instance closed")
	}
	mxlInst := s.handles.MXL()
	if mxlInst == nil {
		return nil, fmt.Errorf("mxl instance closed")
	}
	if err := requireListed(s.handles.DomainPath(), s.key.flowID); err != nil {
		return nil, fmt.Errorf("NewReader: %w", err)
	}
	iface, err := resolveInterface(fabInst, o.Selector, s.key.provider, e.wantInterface)
	if err != nil {
		return nil, err
	}
	e.boundInterface = iface.Address.Node
	reader, err := newReader(mxlInst, s.key.flowID)
	if err != nil {
		return nil, fmt.Errorf("NewReader: %w", err)
	}
	initiator, err := fabInst.NewInitiator()
	if err != nil {
		_ = reader.Close()
		return nil, fmt.Errorf("NewInitiator: %w", err)
	}
	place := func() func() { return func() {} }
	if s.handles.OnMxlfs() {
		place = func() func() {
			return o.Placer.Acquire(s.handles.DomainPath(), s.key.flowID, mirrorRef(e.key))
		}
	}
	release, info, err := setUpInitiator(initiator, place, fabrics.InitiatorConfig{
		Interface: iface,
		Reader:    reader,
		Options:   initiatorOptions(s.cfg),
	}, targetInfoStr, fabrics.ParseTargetInfo)
	if err != nil {
		_ = reader.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	progress := progressFuncFor(initiator, iface.Caps.Flags)
	link := &sourceLink{reader: reader, initiator: initiator, info: info, progress: progress,
		cancel: cancel, done: make(chan struct{}), release: release}
	tr := linkTracker{sourceEntry: e, link: link}
	probe := func() (uint64, error) {
		rt, err := reader.Runtime()
		if err != nil {
			return 0, err
		}
		return rt.HeadIndex, nil
	}
	if s.continuous {
		rate := s.cfg.Common.GrainRate
		untilIndex := func(index uint64) time.Duration { return time.Duration(mxl.NsUntilIndex(index, rate)) }
		batch, interval, poll := s.sampleTiming(e.targetSyncHint)
		from := func() uint64 {
			if at := s.producerFrom.Load(); at > 0 {
				return at
			}
			return s.producerStart(reader)
		}
		go runSampleTransferLoop(ctx, link.done, s.key.flowID, probe, from,
			newSampleTransfer(reader, initiator, uint64(s.cfg.Continuous.BufferLength)),
			progress, initiator.MakeProgressNonBlocking, batch, s.maxBatch, untilIndex, poll, interval, tr)
	} else {
		transfer := newGrainTransfer(reader, initiator, s.cfg.Common.Format == mxl.FormatData, sliceBytes(s.cfg), s.sliceBatch)
		go runTransferLoop(ctx, link.done, s.key.flowID, probe, transfer, progress, initiator.MakeProgressNonBlocking, s.poll, s.interval, tr)
	}
	return link, nil
}

// setupInitiator is what setUpInitiator does to an initiator.
type setupInitiator interface {
	Setup(fabrics.InitiatorConfig) error
	AddTarget(*fabrics.TargetInfo) error
	Close() error
}

// setUpInitiator places the flow's ring, sets the initiator up and adds
// the target. A registered ring cannot move, so place runs before Setup,
// and every failure releases the placement after the initiator is
// closed. The returned release is the link's.
func setUpInitiator(in setupInitiator, place func() func(), cfg fabrics.InitiatorConfig,
	targetInfoStr string, parse func(string) (*fabrics.TargetInfo, error)) (func(), *fabrics.TargetInfo, error) {

	release := place()
	if err := in.Setup(cfg); err != nil {
		_ = in.Close()
		release()
		return nil, nil, fmt.Errorf("Initiator.Setup: %w", err)
	}
	info, err := parse(targetInfoStr)
	if err != nil {
		_ = in.Close()
		release()
		return nil, nil, fmt.Errorf("ParseTargetInfo: %w", err)
	}
	if err := in.AddTarget(info); err != nil {
		_ = info.Close()
		_ = in.Close()
		release()
		return nil, nil, fmt.Errorf("%w: %w", errAddTargetFailed, err)
	}
	return release, info, nil
}

// newSampleTransfer is the SampleTransferFunc of a continuous flow. The
// payload of a run is read off the reader's view of it once: libmxl
// publishes no sample width, but a view's channel stride is the width
// times the buffer length.
func newSampleTransfer(r *mxl.Reader, in *fabrics.Initiator, bufferLength uint64) SampleTransferFunc {
	var frameBytes uint64
	return func(end uint64, count int) (uint64, error) {
		if frameBytes == 0 && bufferLength > 0 {
			if v, err := r.GetSamplesNonBlocking(end, count); err == nil {
				frameBytes = v.Stride / bufferLength * v.ChannelCount
			}
		}
		if err := in.TransferSamples(end, count); err != nil {
			return 0, err
		}
		return uint64(count) * frameBytes, nil
	}
}

// producerStart is producerStart of the source's flow, read through r.
func (s *sharedSource) producerStart(r *mxl.Reader) uint64 {
	from, err := producerStart(r, s.maxBatch, s.cfg.Common.GrainRate)
	if err != nil {
		ctrl.Log.WithName("mirror-source").Error(err, "producer's first sample not found, starting at the head", "flowID", s.key.flowID)
	}
	return from
}

// producerStart returns the head the producer of an audio flow started
// from, as far as the ring tells. A new ring holds zeros up to its
// producer's first sample. A ring taken over from a producer that died
// holds that one's samples there, which are not to be sent under the
// indices the new one skipped. So unless the ring starts with 10 ms of
// zeros at the flow's rate, it is the head at this moment: what follows
// is this producer's. That also holds when the ring cannot be read. A
// page of it that cannot be (SIGBUS) must not end the gateway.
func producerStart(r *mxl.Reader, readable uint64, rate mxl.Rational) (from uint64, err error) {
	rt, err := r.Runtime()
	if err != nil {
		return 0, fmt.Errorf("Runtime: %w", err)
	}
	head := rt.HeadIndex
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if p := recover(); p != nil {
			from, err = head, fmt.Errorf("read the ring: %v", p)
		}
	}()
	readable = min(backlogWindow(readable), head)
	if readable == 0 || rate.Den <= 0 {
		return head, nil
	}
	v, err := r.GetSamplesNonBlocking(head, int(readable))
	if err != nil {
		return head, fmt.Errorf("GetSamples(%d,%d): %w", head, readable, err)
	}
	zeros := readable
	for ch := range v.ChannelCount {
		a, b, err := v.ChannelFragments(ch)
		if err != nil {
			return head, fmt.Errorf("ChannelFragments(%d): %w", ch, err)
		}
		zeros = min(zeros, leadingZeroSamples(a, b))
	}
	if zeros < uint64(rate.Num/(100*rate.Den)) {
		return head, nil
	}
	return head - readable + zeros, nil
}

// leadingZeroSamples counts the float32 samples in front of the first
// one that is not zero in the consecutive fragments.
func leadingZeroSamples(fragments ...[]byte) (n uint64) {
	for _, f := range fragments {
		for i, b := range f {
			if b != 0 {
				return n + uint64(i/4)
			}
		}
		n += uint64(len(f) / 4)
	}
	return n
}

// sampleTiming is, for a target whose flow has the sync hint target,
// the samples one transfer carries, the time they cover and how often
// the loop polls the head.
func (s *sharedSource) sampleTiming(target uint32) (batch uint64, interval, poll time.Duration) {
	rate := s.cfg.Common.GrainRate
	batch = sampleBatch(s.cfg.Common.MaxSyncBatchSizeHint, target, rate)
	if s.maxBatch > 0 && batch > s.maxBatch {
		batch = s.maxBatch
	}
	poll = s.poll
	if poll <= 0 {
		poll = defaultSamplePollInterval(rate, batch)
	}
	if poll <= 0 {
		poll = 2 * time.Millisecond
	}
	return batch, s.interval * time.Duration(batch), poll
}

// sampleBatch is the samples one transfer of a continuous flow carries:
// the source flow's maxSyncBatchSizeHint, as tools/mxl-fabrics-demo/demo.cpp
// sends, but no more than the target's bounce-buffer entry holds, which
// is the target flow's sync hint. libmxl-fabrics rejects a larger batch
// for good. A target gateway that does not publish its hint (target 0)
// created its flow without options, so its entry holds libmxl's
// default of 10 ms.
func sampleBatch(source, target uint32, rate mxl.Rational) uint64 {
	if target == 0 {
		target = 1
		if rate.Den > 0 && rate.Num > 0 {
			target = max(uint32(rate.Num/(100*rate.Den)), 1)
		}
	}
	if source == 0 {
		return uint64(target)
	}
	return uint64(min(source, target))
}

// detachTimeout bounds how long a removed target's disconnect is driven
// before its initiator is destroyed.
const detachTimeout = 500 * time.Millisecond

// drainRemoved drives a removed target's disconnect, which completes
// once progress stops returning not-ready, for up to detachTimeout. An
// interrupt is checked as in a transfer.
func drainRemoved(progress, poll ProgressFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), detachTimeout)
	defer cancel()
	_, _ = awaitTransfer(ctx, progress, poll, time.Now(), 0)
}

// detach stops the mirror's loop, removes its target and closes its
// initiator and reader.
func (o *libmxlOpener) detach(link *sourceLink) {
	if link == nil {
		return
	}
	link.stop()
	// A target the initiator evicted (evictDeadEndpoints in
	// RCInitiator.cpp) is not removed again, which only fails with "not
	// found". One given up for staying not-ready or never connecting is
	// still held and is removed, so the initiator shuts it down.
	if link.removesTarget() {
		if err := link.initiator.RemoveTarget(link.info); err != nil {
			ctrl.Log.WithName("source").V(1).Info("RemoveTarget", "error", err.Error())
		} else {
			drainRemoved(link.progress, link.initiator.MakeProgressNonBlocking)
		}
	}
	if link.initiator != nil {
		_ = link.initiator.Close()
	}
	if link.release != nil {
		link.release()
	}
	if link.info != nil {
		_ = link.info.Close()
	}
	if link.reader != nil {
		_ = link.reader.Close()
	}
}

// maxMirrorLag is how far lastSent may trail the live head before the
// loop stops catching up grain by grain and resyncs to the head. Kept
// below the producer's ring depth, a handful of grains, so a normal
// one- or two-grain catch-up does not resync.
const maxMirrorLag int64 = 4

// defaultReaderStallAfter is the head-index inactivity window behind
// ReasonReaderNotAdvancing. Matches defaultStuckHandshakeAfter so both
// sides of a mirror describe a wedge over the same period.
const defaultReaderStallAfter = 20 * time.Second

// progressTracker is what a transfer loop reports to.
type progressTracker interface {
	recordHead(head uint64, at time.Time)
	recordCompleted(idx, bytes uint64, late bool, at time.Time)
	recordDropped(outstanding bool)
	// recordTargetEvicted marks the target as evicted by the initiator,
	// so detach does not remove it again.
	recordTargetEvicted()
	// recordPostFailed keeps a post the initiator rejected for good.
	recordPostFailed(err error)
	recordAgedOut(at time.Time)
	recordSkipped(samples uint64)
	recordPassedOver(reason unsentReason, grains uint64)

	// source is the mirror's source recorder, never nil.
	source() SourceRecorder
}

// unsentReason says why the grain transfer loop did not offer a grain.
type unsentReason string

const (
	// unsentResync is a grain the loop jumped over when it trailed the
	// head by more than maxMirrorLag.
	unsentResync unsentReason = "resync"
	// unsentAgedOut is a grain whose slot the producer had reused.
	unsentAgedOut unsentReason = "aged_out"
)

// recordCompleted counts a transfer MakeProgress reported complete.
func (e *sourceEntry) recordCompleted(idx, bytes uint64, late bool, at time.Time) {
	e.bytes.Add(bytes)
	e.lastCompleted.Store(idx)
	t := at
	e.lastSentAt.Store(&t)
	e.progress.Add(1)
	if late {
		e.late.Add(1)
	}
}

func (e *sourceEntry) source() SourceRecorder {
	if e.rec == nil {
		return noopSource{}
	}
	return e.rec
}

// recordTargetEvicted is the link's to act on; see linkTracker.
func (e *sourceEntry) recordTargetEvicted() {}

// recordPostFailed keeps the text of a post the initiator rejected for
// good, which observedState publishes while the mirror waits to add its
// target again.
func (e *sourceEntry) recordPostFailed(err error) {
	msg := err.Error()
	e.postError.Store(&msg)
}

// recordDropped marks the target given up, counting the transfer that
// was outstanding on it.
func (e *sourceEntry) recordDropped(outstanding bool) {
	if outstanding {
		e.lost.Add(1)
	}
	e.dropped.Store(true)
}

func (e *sourceEntry) recordAgedOut(at time.Time) {
	t := at
	e.agedOutAt.Store(&t)
}

// recordHead stamps headAdvancedAt only on a changed head, so the
// timestamp measures how long the reader has stood still rather than
// how long ago the loop last polled it.
func (e *sourceEntry) recordHead(head uint64, at time.Time) {
	if e.headAdvancedAt.Load() != nil && e.lastHead.Load() == head {
		return
	}
	e.lastHead.Store(head)
	t := at
	e.headAdvancedAt.Store(&t)
}

func (e *sourceEntry) recordSkipped(samples uint64) {
	e.skipped.Add(samples)
}

func (e *sourceEntry) recordPassedOver(reason unsentReason, grains uint64) {
	switch reason {
	case unsentResync:
		e.resyncGrains.Add(grains)
	case unsentAgedOut:
		e.agedOutGrains.Add(grains)
	}
}

// isReaderAgedOut reports whether the error returned by
// a grain read or TransferGrain is the libmxl "the writer
// has lapped the reader" signal.
func isReaderAgedOut(err error) bool {
	return err != nil && strings.Contains(err.Error(), readerAgedOutMarker)
}

// closeEntry detaches one mirror: its status flusher and link, reader
// included, stopped. The last mirror to leave drops the shared source.
// A no-op when key holds nothing.
func (r *SourceReconciler) closeEntry(key types.NamespacedName) {
	r.mu.Lock()
	entry := r.sources[key]
	delete(r.sources, key)
	if entry != nil && entry.shared != nil {
		s := entry.shared
		if s.detach(key) && s.attaching == 0 && r.shared[s.key] == s {
			r.dropShared(s)
		}
	}
	r.mu.Unlock()
	if entry == nil {
		return
	}
	// Both outside r.mu: stopFlusher waits on a goroutine that takes
	// r.mu itself, and detach crosses into libmxl-fabrics.
	stopFlusher(entry)
	r.detachLink(entry)
}

// closeSharedSource tears s down, every mirror's link and reader with it,
// and returns the mirrors that were attached so the caller can have them
// attached to a fresh source. The flow's sources on other providers go
// too, as they read through the same libmxl reader. Used by the paths
// that invalidate the readers: an origin rotation and the reader-stall
// rebuild. It returns none when s was torn down before, by another mirror
// of the flow that saw the same rotation; the source opened since is not
// touched.
func (r *SourceReconciler) closeSharedSource(s *sharedSource) []types.NamespacedName {
	r.mu.Lock()
	if r.shared[s.key] != s {
		r.mu.Unlock()
		return nil
	}
	var entries []*sourceEntry
	for k, of := range r.shared {
		if k.ref() == s.key.ref() {
			entries = append(entries, of.detachAll()...)
			r.dropShared(of)
		}
	}
	keys := make([]types.NamespacedName, 0, len(entries))
	for _, e := range entries {
		if r.sources[e.key] == e {
			delete(r.sources, e.key)
		}
		keys = append(keys, e.key)
	}
	r.mu.Unlock()

	// Side by side: a loop ends its read only after up to
	// sourceReadTimeout, a target that does not answer holds its link for
	// up to detachTimeout, and no mirror is attached again before the last
	// link is gone.
	var wg sync.WaitGroup
	for _, e := range entries {
		wg.Go(func() {
			stopFlusher(e)
			r.detachLink(e)
		})
	}
	wg.Wait()
	return keys
}

// closeMirrorSource tears down the shared source key transfers
// through and returns every mirror that was on it, key included.
func (r *SourceReconciler) closeMirrorSource(key types.NamespacedName) []types.NamespacedName {
	r.mu.Lock()
	entry := r.sources[key]
	r.mu.Unlock()
	if entry == nil || entry.shared == nil {
		r.closeEntry(key)
		return []types.NamespacedName{key}
	}
	keys := r.closeSharedSource(entry.shared)
	if !slices.Contains(keys, key) {
		keys = append(keys, key)
	}
	return keys
}

// detachLink stops one mirror's link and closes its reader.
func (r *SourceReconciler) detachLink(e *sourceEntry) {
	if e.link == nil || r.opener == nil {
		return
	}
	r.opener.detach(e.link)
	r.releaseReader(e.flowRef())
}

// stopFlusher stops one mirror's status flusher and waits for it.
func stopFlusher(e *sourceEntry) {
	if e.flusherCancel != nil {
		e.flusherCancel()
	}
	if e.flusherDone != nil {
		<-e.flusherDone
	}
}

// sourceProgressState is the SourceProgress condition the source
// gateway publishes via server-side apply.
type sourceProgressState struct {
	status   metav1.ConditionStatus
	reason   string
	message  string
	attempts uint32
	// rebuildReader marks the states only a fresh FlowReader resolves,
	// so the flusher does not have to re-derive that from the reason:
	// ReaderAgedOut is published both for a reader that skipped once
	// and kept delivering and for one stuck outside the ring, and only
	// the second is a wedge.
	rebuildReader bool
	// lastSentAt is the wall-clock of the most recent successful
	// TransferGrain, which the flusher renews into the source's
	// heartbeat Lease. The target-side stuck-handshake watchdog reads
	// it there to discriminate "source is sending but target is
	// wedged" from "source is idle". Unset before the first transfer.
	lastSentAt *time.Time
	// boundInterface is the address the initiator is bound to, empty
	// when no initiator is.
	boundInterface string
}

// publishSourceProgress writes a single SourceProgress condition
// onto the MxlFlowMirror's status using server-side apply with
// FieldOwner=mxl-source-gateway, so the writer never collides with
// the target-side gateway or the operator on neighbouring fields.
// The payload is the conditions slice and nothing else, so a stray
// zero value never overwrites a foreign-owned status field.
//
// The condition keeps its transition time while its status holds,
// carried from what this gateway last wrote (publishedConditions). The
// cache is read only before the first write, and a mirror it does not
// have takes now, the same as a first publish.
func (r *SourceReconciler) publishSourceProgress(ctx context.Context, key types.NamespacedName, state sourceProgressState) error {
	recordProgress(r.Recorder, key, mxlv1alpha1.ConditionTypeSourceProgress,
		state.reason, state.message)
	var live mxlv1alpha1.MxlFlowMirror
	if err := r.Get(ctx, key, &live); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get mirror for status flush: %w", err)
	}
	cond := r.published.carry(key,
		apimeta.FindStatusCondition(live.Status.Conditions, mxlv1alpha1.ConditionTypeSourceProgress),
		metav1.Condition{
			Type:    mxlv1alpha1.ConditionTypeSourceProgress,
			Status:  state.status,
			Reason:  state.reason,
			Message: state.message,
		})
	patch := &unstructured.Unstructured{}
	patch.SetGroupVersionKind(mxlv1alpha1.GroupVersion.WithKind("MxlFlowMirror"))
	patch.SetNamespace(key.Namespace)
	patch.SetName(key.Name)
	conditionsField := []any{map[string]any{
		"type":               cond.Type,
		"status":             string(cond.Status),
		"reason":             cond.Reason,
		"message":            cond.Message,
		"lastTransitionTime": cond.LastTransitionTime.UTC().Format(time.RFC3339),
	}}
	status := map[string]any{
		"conditions": conditionsField,
	}
	if state.reason == mxlv1alpha1.ReasonAddTargetFailed {
		status["attemptCount"] = int64(state.attempts)
		status["lastError"] = state.message
	} else {
		status["attemptCount"] = int64(0)
		status["lastError"] = ""
	}
	if state.boundInterface != "" {
		// Omitted when no initiator is bound, which releases the field.
		status["sourceInterface"] = state.boundInterface
	}
	if err := unstructured.SetNestedField(patch.Object, status, "status"); err != nil {
		return fmt.Errorf("build SSA payload: %w", err)
	}
	if err := r.Status().Patch(ctx, patch, client.Apply,
		client.FieldOwner(sourceFieldOwner),
		client.ForceOwnership,
	); err != nil {
		return err
	}
	r.published.written(key, cond)
	return nil
}

// startFlusher launches the per-mirror status flusher. The flusher
// ticks at r.FlushInterval and publishes SourceProgress only when
// the observed state has transitioned, so a steady-state mirror
// produces zero status writes.
func (r *SourceReconciler) startFlusher(entry *sourceEntry) {
	if entry.flusherCancel != nil {
		return
	}
	interval := r.FlushInterval
	if interval <= 0 {
		interval = 1 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	entry.flusherCancel = cancel
	entry.flusherDone = done
	go r.runFlusher(ctx, done, entry, interval)
}

// runFlusher is the per-mirror status flusher loop. Tracks the most
// recently published condition so a steady stream of grains does
// not turn into a steady stream of API writes.
func (r *SourceReconciler) runFlusher(ctx context.Context, done chan struct{}, entry *sourceEntry, interval time.Duration) {
	defer close(done)
	key := entry.key
	t := time.NewTicker(interval)
	defer t.Stop()

	var last sourceProgressState
	var retry publishBackoff
	beat := heartbeat{side: mxlv1alpha1.MirrorSideSource, owner: sourceFieldOwner, mirror: key, holder: r.NodeName}
	first := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		// An entry added against a TargetInfo the target has since
		// replaced is waiting for its reconcile to re-add it, and
		// publishes nothing meanwhile: its transfers go to the replaced
		// fabric side, and a publish here would tell the target that a
		// source is sending into its new one before any source has been
		// added to it.
		if r.attachedToReplacedTarget(ctx, entry) {
			continue
		}
		// A loop that gave its target up has stopped; only adding the
		// target again resumes the mirror. The re-add is Reconcile's,
		// queued rather than run here, so it never races the worker
		// reconciling the same mirror.
		if entry.dropped.Load() && !entry.redialQueued.Load() && r.enqueueRedial(key) {
			entry.redialQueued.Store(true)
		}
		if entry.progress.Load() > 0 {
			r.clearRedials(key)
		}
		state := observedState(entry, r.readerStallAfter())
		state.boundInterface = entry.boundInterface

		// A reader that has stopped feeding the fabric is the one wedge
		// neither side of the mirror resolves on its own. The target's
		// stuck-handshake watchdog is gated on the source's heartbeat
		// postdating its own fabric open, and a reader that transfers
		// nothing never advances lastSentAt, so the target reads the
		// mirror as an idle producer and declines to rebuild.
		// Reporting the wedge and waiting for the other side leaves
		// the mirror Degraded indefinitely; reopening the reader here
		// is what ends it, and it is the same recovery an operator
		// gets by deleting the mirror and letting the requestor
		// recreate it.
		// Asked of every failing state rather than only the ones a
		// reopen resolves: TransfersNotLanding is reached without asking
		// for one, and a reader on a flow nothing writes has nothing to
		// send however its own failure reads.
		//
		// Not while the reader delivered within the stall window. A
		// producer that restarts jumps its head, which reads as a reader
		// that fell behind for a whole window; one that crashes again
		// meanwhile is usually back within seconds, and the reader still
		// open on its flow then misses nothing.
		if state.status == metav1.ConditionFalse && !sentWithin(state, r.readerStallAfter()) &&
			r.writerGone(entry.flowRef()) {
			state.status = metav1.ConditionFalse
			state.reason = mxlv1alpha1.ReasonSourceWriterGone
			state.message = "flow has no live writer; releasing the source reader so the flow can be reclaimed"
			if err := r.publishSourceProgress(ctx, key, state); err != nil {
				ctrl.Log.WithName("source-flush").Error(err, "publish",
					"mirror", key, "reason", state.reason)
			}
			ctrl.Log.WithName("source-flush").Info(
				"flow has no live writer; releasing source reader",
				"mirror", key, "flowID", entry.flowID())
			// Returning first for the same reason the reopen path does:
			// closeSourceHandles waits on flusherDone, which this
			// goroutine closes. Queued because the pass that waits for the
			// writer has to follow the close: the publish above may have
			// failed, or its event been reconciled while the entry was
			// still there.
			go func() {
				r.closeEntry(key)
				r.reopenEvicted(context.Background(), key)
			}()
			return
		}

		if state.rebuildReader {
			switch {
			case r.readerRebuildsExhausted(entry.sourceKey()):
				state.reason = ReasonReaderRebuildCapReached
				state.message = fmt.Sprintf("%s; unresolved across %d reopens",
					state.message, maxReaderRebuilds)
			case entry.beginRebuild():
				attempt := r.bumpReaderRebuilds(entry.sourceKey())
				if err := r.publishSourceProgress(ctx, key, state); err != nil {
					ctrl.Log.WithName("source-flush").Error(err, "publish",
						"mirror", key, "reason", state.reason)
				}
				ctrl.Log.WithName("source-flush").Info(
					"source reader wedged; reopening reader",
					"mirror", key, "reason", state.reason, "attempt", attempt)
				// Returning first is what makes the reopen safe:
				// closeSourceHandles waits on flusherDone, and this
				// goroutine is the one that closes it.
				go r.dispatchReaderRebuild(key)
				return
			default:
				// A reopen is already in flight for this entry.
				continue
			}
		}
		if state.status == metav1.ConditionTrue &&
			state.reason == mxlv1alpha1.ReasonRecovered {
			r.clearReaderRebuilds(entry.sourceKey())
		}

		if state.lastSentAt != nil {
			beat.renew(ctx, r.Client, *state.lastSentAt, interval)
		}
		if !first && sourceStateEqual(state, last) {
			continue
		}
		// A failed publish leaves last alone, so the state is offered
		// again; the backoff decides when.
		now := time.Now()
		if !retry.due(now) {
			continue
		}
		if err := r.publishSourceProgress(ctx, key, state); err != nil {
			retry.failed(now, interval)
			ctrl.Log.WithName("source-flush").Error(err, "publish",
				"mirror", key, "reason", state.reason, "retryIn", retry.wait)
			continue
		}
		retry.succeeded()
		last = state
		first = false
	}
}

// redial is one mirror's run of re-adds of a target its loop gave up.
type redial struct {
	count     uint32
	notBefore time.Time
}

// takeRedial reports how long key's next re-add has to wait. When it
// may run now, it is counted and the wait after it is armed, and the
// returned attempt is its number.
func (r *SourceReconciler) takeRedial(key types.NamespacedName) (time.Duration, uint32) {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	d := r.redials[key]
	if wait := d.notBefore.Sub(now); wait > 0 {
		return wait, d.count
	}
	if r.redials == nil {
		r.redials = make(map[types.NamespacedName]redial)
	}
	d.count++
	d.notBefore = now.Add(backoffFor(d.count))
	r.redials[key] = d
	return 0, d.count
}

// retire releases the recorder of a mirror that is gone.
func (r *SourceReconciler) retire(key types.NamespacedName) {
	r.published.forget(key)
	if r.Recorders != nil {
		r.Recorders.ReleaseSource(key)
	}
}

func (r *SourceReconciler) clearRedials(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.redials, key)
}

// enqueueRedial asks for a reconcile of key. An event the queue has no
// room for is not waited for; the flusher asks again on its next tick.
func (r *SourceReconciler) enqueueRedial(key types.NamespacedName) bool {
	if r.redialEvents == nil {
		return false
	}
	select {
	case r.redialEvents <- mirrorEvent(key):
		return true
	default:
		return false
	}
}

func mirrorEvent(key types.NamespacedName) event.GenericEvent {
	return event.GenericEvent{Object: &mxlv1alpha1.MxlFlowMirror{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}}
}

// attachedToReplacedTarget reports whether the mirror now publishes a
// TargetInfo other than the one entry was added against.
func (r *SourceReconciler) attachedToReplacedTarget(ctx context.Context, entry *sourceEntry) bool {
	var mirror mxlv1alpha1.MxlFlowMirror
	if err := r.Get(ctx, entry.key, &mirror); err != nil {
		return false
	}
	return !entry.servesDescriptorOf(&mirror)
}

// bumpReaderRebuilds records one more consecutive reopen of the shared
// source and returns the new count.
func (r *SourceReconciler) bumpReaderRebuilds(skey sourceKey) uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rebuilds == nil {
		r.rebuilds = make(map[sourceKey]uint32)
	}
	r.rebuilds[skey]++
	return r.rebuilds[skey]
}

// beginRebuild claims the reader rebuild for this mirror's shared
// source, so a second flusher tick -- this mirror's or that of any
// other mirror of the source -- cannot spawn a competing reopen.
func (e *sourceEntry) beginRebuild() bool {
	if e.shared == nil {
		return true
	}
	return e.shared.rebuilding.CompareAndSwap(false, true)
}

// writerGone reports whether the flow has no live writer. A nil seam,
// or an error asking, answers false: the check exists to stop a futile
// reopen, and failing to get an answer is not grounds for tearing down
// a mirror that may be healthy. ErrFlowNotFound is the exception,
// because it is an answer.
func (r *SourceReconciler) writerGone(ref mxlv1alpha1.FlowRef) bool {
	if r.writerLiveFn == nil || ref.ID == "" {
		return false
	}
	live, err := r.writerLiveFn(ref)
	if err != nil {
		// The flow is not in this node's domain, so nothing here
		// writes it and no reader can be opened on it. Answering
		// "assume live" sends the mirror into an open that returns
		// this same status, which the reconciler has nowhere to put
		// but a returned error: a failure to retry rather than a state
		// to publish, so the mirror carries no reason and the retry
		// repeats for as long as it exists.
		if errors.Is(err, mxl.ErrFlowNotFound) {
			return true
		}
		ctrl.Log.WithName("source-flush").V(1).Info(
			"writer liveness check failed; assuming the writer is live",
			"flow", ref.Name(), "error", err.Error())
		return false
	}
	return !live
}

// sourceProgressReads reports whether the mirror already carries the
// given reason on its SourceProgress condition. Used to keep a mirror
// parked on an absent writer from rewriting the same condition, and
// emitting the same event, on every retry.
func sourceProgressReads(mirror *mxlv1alpha1.MxlFlowMirror, reason string) bool {
	cond := apimeta.FindStatusCondition(mirror.Status.Conditions,
		mxlv1alpha1.ConditionTypeSourceProgress)
	return cond != nil && cond.Reason == reason
}

// readerRebuildsExhausted reports whether the shared source has used
// its reopen budget.
func (r *SourceReconciler) readerRebuildsExhausted(skey sourceKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rebuilds[skey] >= maxReaderRebuilds
}

// clearReaderRebuilds returns the shared source's full reopen budget.
// Called once grains flow again, so a reader that wedges later is not
// judged on a stall it already recovered from.
func (r *SourceReconciler) clearReaderRebuilds(skey sourceKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.rebuilds, skey)
}

func (r *SourceReconciler) dispatchReaderRebuild(key types.NamespacedName) {
	if r.rebuildFn != nil {
		r.rebuildFn(key)
		return
	}
	r.rebuildWedgedReader(context.Background(), key)
}

// rebuildWedgedReader drops the wedged reader and the links on it and
// queues every mirror that was on it to open fresh ones. The whole shared
// source goes, not just this mirror's link: every mirror's reader was
// opened on the same flow, so one left on a ring the producer replaced is
// not alone.
//
// Reconcile does the reopen rather than this function: it already
// owns provider resolution, the AddTarget attempt counter and the
// flusher handoff, and a second open path here would be a copy of
// all three that could drift.
func (r *SourceReconciler) rebuildWedgedReader(ctx context.Context, key types.NamespacedName) {
	for _, k := range r.closeMirrorSource(key) {
		r.reopenEvicted(ctx, k)
	}
}

// readerStallAfter returns the configured reader-stall window,
// falling back to defaultReaderStallAfter when unset.
func (r *SourceReconciler) readerStallAfter() time.Duration {
	if r.ReaderStallAfter > 0 {
		return r.ReaderStallAfter
	}
	return defaultReaderStallAfter
}

// sentWithin reports whether a transfer completed in the last d.
func sentWithin(s sourceProgressState, d time.Duration) bool {
	return s.lastSentAt != nil && time.Since(*s.lastSentAt) <= d
}

// sourceStateEqual reports whether two sourceProgressState values
// would publish a status an observer could tell apart. lastSentAt is
// not part of the status: it is the source's heartbeat, which the
// flusher renews in the source's heartbeat Lease.
func sourceStateEqual(a, b sourceProgressState) bool {
	return a.status == b.status && a.reason == b.reason &&
		a.message == b.message && a.attempts == b.attempts && a.boundInterface == b.boundInterface
}

// observedState derives the SourceProgress condition the flusher
// should publish from the atomics on the entry. lastSentAt is
// propagated into every state so the flusher renews the heartbeat
// regardless of which condition is currently being published.
//
// Every fault here is judged against the last grain that reached the
// target rather than against the lifetime transfer count. A mirror
// that delivered for hours and then stopped reads identically to one
// that never started, and the lifetime count reports the history
// instead: it turned a source that had gone dead into ConditionTrue /
// Recovered, and no watchdog on either side of the mirror looks at a
// source that calls itself healthy.
func observedState(entry *sourceEntry, stallAfter time.Duration) sourceProgressState {
	var sent *time.Time
	if p := entry.lastSentAt.Load(); p != nil {
		t := *p
		sent = &t
	}
	attempts := entry.addTargetAttempts.Load()
	if attempts > 0 {
		msg := ""
		if p := entry.lastError.Load(); p != nil {
			msg = *p
		}
		return sourceProgressState{
			status:     metav1.ConditionFalse,
			reason:     mxlv1alpha1.ReasonAddTargetFailed,
			message:    msg,
			attempts:   attempts,
			lastSentAt: sent,
		}
	}
	delivering := sent != nil && time.Since(*sent) <= stallAfter
	// A post the initiator rejects for good fails on every re-add too,
	// so the mirror carries its text rather than only reading as
	// transfers not landing.
	if p := entry.postError.Load(); p != nil && !delivering {
		return sourceProgressState{
			status:     metav1.ConditionFalse,
			reason:     mxlv1alpha1.ReasonTransfersNotLanding,
			message:    "the initiator rejects every transfer: " + *p,
			lastSentAt: sent,
		}
	}
	// An aged-out skip is only evidence about the reader while it is
	// recent. Held for the stall window rather than until the next
	// transfer so a reader skipping every tick stays on one condition
	// instead of flapping it against Recovered, and so a single skip
	// stays visible to an operator for a moment either way.
	agedOut := false
	if at := entry.agedOutAt.Load(); at != nil && time.Since(*at) <= stallAfter {
		agedOut = true
	}

	// The head has not moved: the loop's inner range never runs, so it
	// emits no error and no aged-out skip, and the target reads the
	// mirror as an idle producer and declines to recover. This is what
	// a reader left on a producer's previous flow directory looks like
	// after the producer restarts -- the ring it is mapped onto is
	// gone, so no later grain can ever arrive and only a fresh reader
	// resolves it.
	if at := entry.headAdvancedAt.Load(); at != nil &&
		time.Since(*at) > stallAfter && !delivering {
		return sourceProgressState{
			status: metav1.ConditionFalse,
			reason: mxlv1alpha1.ReasonReaderNotAdvancing,
			message: fmt.Sprintf("reader head stuck at %d for over %s",
				entry.lastHead.Load(), stallAfter),
			rebuildReader: true,
			lastSentAt:    sent,
		}
	}
	// The head is moving and the reader keeps landing outside the
	// producer's ring. Skipping to the head is the loop's own recovery
	// and it works whenever the ring underneath is live, so a reader
	// still aging out a whole stall window after its last delivery is
	// one that cannot reach the live tail at all; only reopening it
	// gets the mirror back.
	if agedOut && !delivering {
		return sourceProgressState{
			status: metav1.ConditionFalse,
			reason: mxlv1alpha1.ReasonReaderAgedOut,
			message: fmt.Sprintf(
				"source reader fell behind writer and has delivered nothing in %s",
				stallAfter),
			rebuildReader: true,
			lastSentAt:    sent,
		}
	}
	// The head is moving, so the producer is alive and the reader is
	// following it, yet nothing has landed at the target. Reporting
	// True here calls that healthy, and it is the state a source sits
	// in when its target publishes an endpoint that never accepts: no
	// transfer completes, so lastSentAt never advances. Left to the
	// target's stuck-handshake watchdog rather than reopened here: the
	// reader is demonstrably reading, and the target gates its own
	// rebuild on seeing this reason.
	if !delivering && !entry.openedAt.IsZero() &&
		time.Since(entry.openedAt) > stallAfter {
		return sourceProgressState{
			status: metav1.ConditionFalse,
			reason: mxlv1alpha1.ReasonTransfersNotLanding,
			message: fmt.Sprintf(
				"reader head at %d is advancing but nothing has reached the target in %s",
				entry.lastHead.Load(), stallAfter),
			lastSentAt: sent,
		}
	}
	if agedOut {
		return sourceProgressState{
			status:     metav1.ConditionFalse,
			reason:     mxlv1alpha1.ReasonReaderAgedOut,
			message:    "source reader fell behind writer; advanced past missed grains",
			lastSentAt: sent,
		}
	}
	if entry.progress.Load() > 0 {
		return sourceProgressState{
			status:     metav1.ConditionTrue,
			reason:     mxlv1alpha1.ReasonRecovered,
			message:    "grain progress observed",
			lastSentAt: sent,
		}
	}
	return sourceProgressState{
		status:     metav1.ConditionTrue,
		reason:     mxlv1alpha1.ReasonHandshakeComplete,
		message:    "initiator running",
		lastSentAt: sent,
	}
}

// SetupWithManager wires the reconciler into the controller-runtime
// Manager.
//
// The MxlFlow watch closes the writer-startup race: when an agent
// on the source node publishes a new MxlFlow (or updates its Origin
// location) the reconciler is woken immediately for any
// MxlFlowMirror with the matching flowID, instead of waiting out
// the exponential backoff that started when the local FlowReader
// open returned FLOW_NOT_FOUND before the writer had created it.
//
// The Lease watch covers the symmetric case on the renew side:
// without it a freshly-renewed Origin Lease only reaches the source
// reconciler at the next MxlFlow status flush, so the same liveness
// signal that wakes the receiver lags arbitrarily on the source.
// The spec.flowID field index keeps the per-event work O(matches)
// instead of a cluster-wide MxlFlowMirror scan.
//
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch
func (r *SourceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.sources == nil {
		r.sources = make(map[types.NamespacedName]*sourceEntry)
	}
	if r.shared == nil {
		r.shared = make(map[sourceKey]*sharedSource)
	}
	if r.attempts == nil {
		r.attempts = make(attemptTable[sourceAddInputs])
	}
	if r.rebuilds == nil {
		r.rebuilds = make(map[sourceKey]uint32)
	}
	if r.redialEvents == nil {
		r.redialEvents = make(chan event.GenericEvent, 64)
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.opener == nil {
		r.opener = &libmxlOpener{
			Domains:      r.Domains,
			NodeName:     r.NodeName,
			Selector:     r.Selector,
			PollInterval: r.PollInterval,
			Placer:       r.Placer,
		}
	}
	if r.writerLiveFn == nil {
		r.writerLiveFn = r.flowActive
	}
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(),
		&mxlv1alpha1.MxlFlowMirror{},
		mirrorFlowIDIndex,
		indexMirrorByFlow,
	); err != nil {
		return fmt.Errorf("index MxlFlowMirror by %s: %w", mirrorFlowIDIndex, err)
	}
	b := ctrl.NewControllerManagedBy(mgr).
		For(&mxlv1alpha1.MxlFlowMirror{}).
		Watches(
			&mxlv1alpha1.MxlFlow{},
			handler.EnqueueRequestsFromMapFunc(r.flowToMirrors),
		).
		Watches(
			&coordinationv1.Lease{},
			handler.EnqueueRequestsFromMapFunc(r.leaseToMirrors),
			builder.WithPredicates(leaseInMxlSystem()),
		).
		WatchesRawSource(source.Channel(r.redialEvents, &handler.EnqueueRequestForObject{}))
	// The descriptor reaching the cache after the mirror's hash is what
	// wakes a mirror that waits for it. It shares the mirror's name.
	b = b.Watches(&mxlv1alpha1.MxlFlowMirrorTarget{}, &handler.EnqueueRequestForObject{})
	return b.Named("mxlflowmirror-source").
		WithOptions(controller.Options{MaxConcurrentReconciles: sourceConcurrentReconciles}).
		Complete(r)
}

// leaseInMxlSystem confines the Lease watch to the namespace the
// agent publishes Origin Leases in. Leader-election Leases in
// kube-system and node Leases in kube-node-lease would otherwise
// wake every source reconciler on every renew tick. The receiver
// reconciler uses the same predicate; the two packages cannot share
// it because gateway and operator are separate modules with no
// shared internal package.
// The mirror heartbeat Leases in the same namespace renew every few
// seconds per mirror side and are left out as well.
func leaseInMxlSystem() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetNamespace() == mxlv1alpha1.LeaseNamespace &&
			!mxlv1alpha1.IsMirrorLease(obj.GetLabels())
	})
}

// leaseToMirrors maps an Origin Lease event to reconcile requests
// for source-side MxlFlowMirrors on this gateway's node. The Lease
// name encodes (flowID, nodeName); a Lease whose nodeName is not
// r.NodeName is dropped so an N-pod, M-flow cluster does not see
// N*M wakeups per renew tick. Matches are narrowed to mirrors whose
// SourceNode equals r.NodeName: the field index is single-key on
// spec.flowID, the SourceNode filter is the in-memory second pass.
func (r *SourceReconciler) leaseToMirrors(ctx context.Context, obj client.Object) []reconcile.Request {
	lease, ok := obj.(*coordinationv1.Lease)
	if !ok {
		return nil
	}
	ref, nodeName, ok := mxlv1alpha1.ParseLeaseNameFor(lease.Name)
	if !ok {
		return nil
	}
	if nodeName != r.NodeName {
		return nil
	}
	var mirrors mxlv1alpha1.MxlFlowMirrorList
	if err := r.List(ctx, &mirrors, client.MatchingFields{mirrorFlowIDIndex: ref.Name()}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(mirrors.Items))
	for i := range mirrors.Items {
		m := &mirrors.Items[i]
		if m.Spec.SourceNode != r.NodeName {
			continue
		}
		out = append(out, reconcile.Request{
			NamespacedName: client.ObjectKeyFromObject(m),
		})
	}
	return out
}

// flowToMirrors maps an MxlFlow event to reconcile requests for any
// source-side MxlFlowMirror whose spec.flowID matches and whose
// sourceNode is this gateway's node. Cluster-wide list because
// mirrors live in arbitrary user namespaces.
func (r *SourceReconciler) flowToMirrors(ctx context.Context, obj client.Object) []reconcile.Request {
	flow, ok := obj.(*mxlv1alpha1.MxlFlow)
	if !ok {
		return nil
	}
	var mirrors mxlv1alpha1.MxlFlowMirrorList
	if err := r.List(ctx, &mirrors); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range mirrors.Items {
		m := &mirrors.Items[i]
		if m.Ref() == flow.Ref() && m.Spec.SourceNode == r.NodeName {
			out = append(out, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: m.Namespace,
					Name:      m.Name,
				},
			})
		}
	}
	return out
}

// samplePollOversample is how many times per transfer batch the sample
// loop polls the head. Polling once per batch is two free-running
// clocks of the same rate: they drift against each other, so one poll
// finds nothing and the next finds two batches.
const samplePollOversample = 2

// defaultSamplePollInterval is the poll interval of a continuous flow:
// the time one xferBatch spans at the flow's sample rate, divided by
// samplePollOversample. Zero when the rate or batch is unusable.
func defaultSamplePollInterval(rate mxl.Rational, xferBatch uint64) time.Duration {
	if xferBatch == 0 || rate.Den <= 0 || rate.Num <= 0 {
		return 0
	}
	batch := time.Duration(int64(time.Second) * int64(rate.Den) * int64(xferBatch) / int64(rate.Num))
	return batch / samplePollOversample
}
