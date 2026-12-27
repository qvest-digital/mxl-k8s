package flowpublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/qvest-digital/mxl-k8s/agent/internal/flowlock"
	"github.com/qvest-digital/mxl-k8s/api/mxlfs"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// FlowDirSuffix is the directory-name suffix the MXL SDK uses for
// per-flow directories under a domain.
const FlowDirSuffix = ".mxl-flow"

// FlowDefName is the manifest filename inside a flow directory.
const FlowDefName = "flow_def.json"

// LeaseRenewer is the slice of the originlease.Manager surface the
// Publisher needs. Splitting the concrete type out keeps tests free
// of a Lease-aware kube client and lets a future Manager change its
// internals without churning every Publisher test fixture.
type LeaseRenewer interface {
	Renew(ctx context.Context, flowID string) error
	Release(ctx context.Context, flowID string) error
}

// Publisher creates and updates MxlFlow resources based on flow
// directories the agent observes under the domain.
type Publisher struct {
	Client     client.Client
	DomainPath string
	NodeName   string

	// Domain is the MxlDomain whose directory DomainPath is. Empty is
	// the primary domain, whose flows keep the object names they had
	// before domains existed. The same flow id in another domain is
	// another flow, so every object this publisher touches is named
	// for the pair.
	Domain string

	// Lease publishes a coordination.k8s.io Lease per Origin flow so
	// the operator and dispatcher can skip Origin locations whose
	// owner has stopped renewing. Nil disables Lease publication --
	// existing tests that don't care about Leases continue to work.
	Lease LeaseRenewer

	// IsOutput reports whether a flow is a redundancy set's output, which
	// is not published as a location. Nil publishes every flow. A flow
	// it cannot answer for is not published; the promote pass of
	// RunLocalRescan asks again while a writer holds the flow.
	IsOutput func(ctx context.Context, domain, flowID string) (bool, error)

	// WriterAttached reports whether a writer still holds the flow's
	// directory on this node. Nil takes the flock probe in
	// agent/internal/flowlock, which is libmxl's own test; tests
	// inject a closure so they need no domain on disk.
	WriterAttached func(flowID string) (bool, error)

	// Producer reports whether a pid holding a writer's lock on a flow
	// is a producer's: a process in a pod other than mxl-k8s's own. A
	// producer among the writers makes the node Origin even in a
	// directory a mirror names this node the target of. That is the
	// evidence the mirror inference lacks once a producer has taken over
	// the copy a mirror was filling, which on mxlfs it does with no shim
	// to report the attach. Nil, as off mxlfs, leaves the inference as
	// it is.
	Producer func(ctx context.Context, pid int32) bool

	// Ours reports whether a pid holding a writer's lock on a flow is
	// mxl-k8s's own: a process in one of its pods. A flow whose writers
	// are all its own is no producer's, whatever directory it is in. Nil,
	// as off mxlfs, makes no writer its own.
	Ours func(ctx context.Context, pid int32) bool

	// ReadLocks reads the node's lock table for Producer and Ours to be
	// asked about. Nil reads /proc/locks through agent/internal/flowlock.
	ReadLocks func() (flowlock.Locks, error)

	// ObservedRefresh is how old a location's LastObserved may grow
	// before the rescan stamps it again. Zero takes
	// DefaultObservedRefresh.
	ObservedRefresh time.Duration
}

// DefaultObservedRefresh is the ObservedRefresh a Publisher without one
// uses.
const DefaultObservedRefresh = 5 * time.Minute

// ref is the flow a directory id names in this publisher's domain.
func (p *Publisher) ref(flowID string) mxlv1alpha1.FlowRef {
	return mxlv1alpha1.FlowRef{Domain: p.Domain, ID: flowID}
}

// key is the MxlFlow object name, and the Lease key, for a flow id.
func (p *Publisher) key(flowID string) string { return p.ref(flowID).Name() }

// writerAttached runs the configured probe, defaulting to the flock
// test. An error reports a writer attached, so a probe that cannot
// answer leaves the location as it is rather than demoting a producer
// this node may well still be hosting.
func (p *Publisher) writerAttached(flowID string) (bool, error) {
	if p.WriterAttached != nil {
		return p.WriterAttached(flowID)
	}
	return flowlock.WriterAttached(p.DomainPath, flowID)
}

// readLocks is the lock table producerWrites and onlyOursWrite read,
// read only where a Producer or Ours can ask about it. Unreadable, it
// holds no writer, which leaves the mirror inference as it is.
func (p *Publisher) readLocks(ctx context.Context) flowlock.Locks {
	if p.Producer == nil && p.Ours == nil {
		return nil
	}
	read := p.ReadLocks
	if read == nil {
		read = flowlock.ReadLocks
	}
	locks, err := read()
	if err != nil {
		log.FromContext(ctx).Error(err, "read the node's locks; no producer is found on this pass")
		return nil
	}
	return locks
}

// producerWrites reports whether a producer holds a writer's lock on
// the flow.
func (p *Publisher) producerWrites(ctx context.Context, locks flowlock.Locks, flowID string) bool {
	if p.Producer == nil {
		return false
	}
	pids, err := locks.WriterPIDs(p.DomainPath, flowID)
	if err != nil {
		return false
	}
	for _, pid := range pids {
		if p.Producer(ctx, pid) {
			return true
		}
	}
	return false
}

// onlyOursWrite reports whether the flow has writers and every one is
// mxl-k8s's own.
func (p *Publisher) onlyOursWrite(ctx context.Context, locks flowlock.Locks, flowID string) bool {
	if p.Ours == nil || locks == nil {
		return false
	}
	pids, err := locks.WriterPIDs(p.DomainPath, flowID)
	if err != nil || len(pids) == 0 {
		return false
	}
	for _, pid := range pids {
		if !p.Ours(ctx, pid) {
			return false
		}
	}
	return true
}

// FlowIDFromDirName extracts the flow UUID from a `<uuid>.mxl-flow`
// entry name. Returns ("", false) when name doesn't match the shape.
func FlowIDFromDirName(name string) (string, bool) {
	if !strings.HasSuffix(name, FlowDirSuffix) {
		return "", false
	}
	id := strings.TrimSuffix(name, FlowDirSuffix)
	if id == "" {
		return "", false
	}
	return id, true
}

// readFlowDef reads a flow's flow_def.json by name. A seam for tests,
// which have no mxlfs to show that a lookup of a missing flow waits.
var readFlowDef = os.ReadFile

// PublishAppeared loads flow_def.json from a freshly observed flow
// directory and, for an Origin, writes an MxlFlow describing it. status.locations
// for this node is set to Origin when the agent saw the directory
// before any MxlFlowMirror claims this node as target, otherwise to
// Ready (the gateway target reconciler created the local copy as a
// mirror). Without this distinction every mirror target side would
// also publish Origin, and downstream lookups could be directed at a
// mirror instead of the real producer.
func (p *Publisher) PublishAppeared(ctx context.Context, dirName string) error {
	l := log.FromContext(ctx).WithName("flowpublisher")
	flowID, ok := FlowIDFromDirName(dirName)
	if !ok {
		l.V(1).Info("ignoring non-flow entry", "name", dirName)
		return nil
	}
	// A placeholder only lists the flow here; nothing feeds it until a
	// mirror fills it or a local writer takes it over, and either removes
	// the marker, which brings the directory back through here.
	if mxlv1alpha1.IsPlaceholder(p.DomainPath, flowID) {
		l.V(1).Info("ignoring placeholder", "flowID", flowID)
		return nil
	}
	// A redundancy set's output is merged on each node it is read on and
	// is never a location other nodes mirror from.
	if p.IsOutput != nil {
		isOutput, err := p.IsOutput(ctx, p.Domain, flowID)
		if err != nil {
			// No retry needed here: promoteStaleLocalOrigins calls this
			// again on every rescan tick for a held flow with no MxlFlow.
			return fmt.Errorf("look up redundancy set outputs for %s: %w", flowID, err)
		}
		if isOutput {
			l.V(1).Info("ignoring redundancy set output", "flowID", flowID)
			return nil
		}
	}

	// On mxlfs a lookup of a flow directory that is gone waits for it to
	// come back. A directory removed since it was reported, as a
	// placeholder's once its marker goes, has nothing left to publish.
	listed, err := mxlfs.Listed(p.DomainPath, dirName)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("list %s: %w", p.DomainPath, err)
	}
	if !listed {
		l.V(1).Info("flow directory is gone", "flowID", flowID)
		return nil
	}
	defPath := filepath.Join(p.DomainPath, dirName, FlowDefName)
	raw, err := readFlowDef(defPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", defPath, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s: not valid JSON", defPath)
	}

	attached, err := p.writerAttached(flowID)
	if err != nil {
		l.Error(err, "test flow for an attached writer", "flowID", flowID)
	}
	if !attached {
		// On disk with nothing writing to it. libmxl reclaims a flow
		// directory only when the departing writer can take an
		// exclusive lock, so one outlives its producer by up to a
		// domain sweep and one a mirror was filling outlives the
		// mirror's teardown the same way. Publishing either as a
		// location claims a copy nothing feeds; publishing the second
		// as Origin -- which is what the mirror having gone would make
		// it -- names a mirror target as the flow's producer and
		// resurrects a flow that was just collected.
		l.V(1).Info("flow directory has no attached writer", "flowID", flowID)
		return p.markStale(ctx, flowID)
	}

	// Origin unless a mirror explains the copy. The writer above is
	// attached either way; a mirror naming this node as its target is
	// the evidence that the writer is the gateway's rather than a
	// local producer's, unless Producer finds a producer among the
	// writers.
	phase := mxlv1alpha1.MxlFlowLocationOrigin
	locks := p.readLocks(ctx)
	isMirror, err := p.isMirrorTarget(ctx, flowID)
	if err != nil {
		l.Error(err, "list MxlFlowMirrors; defaulting to Origin", "flowID", flowID)
	} else if isMirror && !p.producerWrites(ctx, locks, flowID) {
		phase = mxlv1alpha1.MxlFlowLocationReady
	}
	// A directory no mirror targets whose only writers are mxl-k8s's own
	// is the gateway's. On mxlfs that is a placeholder the gateway is
	// replacing with one of the flow's current geometry; the checks above
	// can span its steps, finding no marker once the old one is gone, the
	// old definition, and then the new placeholder's writer. Published as
	// Origin, the old definition would overwrite the producer's.
	if phase == mxlv1alpha1.MxlFlowLocationOrigin && p.onlyOursWrite(ctx, locks, flowID) {
		l.V(1).Info("flow directory has only mxl-k8s's own writers", "flowID", flowID)
		return p.markStale(ctx, flowID)
	}

	// Only the Origin creates the MxlFlow. Any other copy holds the
	// definition the object had when the copy was made, so a copy that
	// recreated a deleted object would bring back a geometry the
	// producer may since have changed, and a mirror built from it would
	// recreate the stale copy in turn.
	if phase == mxlv1alpha1.MxlFlowLocationOrigin {
		desired := &mxlv1alpha1.MxlFlow{
			ObjectMeta: metav1.ObjectMeta{Name: p.key(flowID)},
			Spec: mxlv1alpha1.MxlFlowSpec{
				ID:         flowID,
				Domain:     p.Domain,
				Definition: runtime.RawExtension{Raw: raw},
			},
		}
		if err := p.Client.Create(ctx, desired); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("create MxlFlow: %w", err)
			}
			l.V(1).Info("MxlFlow already exists", "flowID", flowID)
		} else {
			l.Info("created MxlFlow", "flowID", flowID)
		}
	}

	// The object outlives its directory: a producer that comes back in
	// a different format publishes a new flow directory under the same
	// name, and Create above leaves the spec of an MxlFlow that already
	// exists untouched. The object then describes a format
	// nothing produces any more, and every consumer reading it -- a
	// compositor sizing its tiles, an NMOS registry, a UI -- is told
	// the wrong one. Only the Origin refreshes it: a mirror target's
	// copy is not authoritative about what the flow is. It does so
	// before claiming Origin, since placeholders and redundancy-set
	// mirrors elsewhere are built from the definition the moment the
	// Origin appears.
	refreshed := phase == mxlv1alpha1.MxlFlowLocationOrigin
	if refreshed {
		if err := p.refreshDefinition(ctx, flowID, raw); err != nil {
			l.Error(err, "refresh flow definition", "flowID", flowID)
		}
	}

	now := metav1.Now()
	// The phase actually written, not the one asked for: upsertLocation
	// refuses to demote an Origin this node already claimed, so a
	// mirror-target inference can come back out as Origin.
	written, err := p.upsertLocation(ctx, flowID, phase, &now, &now)
	if err != nil {
		return err
	}
	// Only the producer side renews a Lease; a mirror target's local
	// copy is not authoritative and must not claim Origin liveness.
	if written == mxlv1alpha1.MxlFlowLocationOrigin && p.Lease != nil {
		if err := p.Lease.Renew(ctx, p.key(flowID)); err != nil {
			l.Error(err, "renew origin lease", "flowID", flowID)
		}
	}
	// A copy inferred to be a mirror target can come back out as the
	// Origin this node already held.
	if written == mxlv1alpha1.MxlFlowLocationOrigin && !refreshed {
		if err := p.refreshDefinition(ctx, flowID, raw); err != nil {
			l.Error(err, "refresh flow definition", "flowID", flowID)
		}
	}
	return nil
}

// refreshDefinition folds the on-disk definition into the MxlFlow's
// spec. The file is authoritative for every key it carries -- libmxl
// writes it whenever it publishes the flow -- while keys the
// object has and the file does not are left alone, because the
// operator or another writer may hold a richer definition than the
// agent can see. A no-op in the common case, so this costs one Get per
// observation and an Update only on a real change.
func (p *Publisher) refreshDefinition(ctx context.Context, flowID string, def []byte) error {
	var fromDisk map[string]json.RawMessage
	if err := json.Unmarshal(def, &fromDisk); err != nil {
		return fmt.Errorf("parse on-disk definition: %w", err)
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var flow mxlv1alpha1.MxlFlow
		if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(flowID)}, &flow); err != nil {
			return err
		}
		merged := map[string]json.RawMessage{}
		if raw := flow.Spec.Definition.Raw; len(raw) > 0 {
			if err := json.Unmarshal(raw, &merged); err != nil {
				// Not an object we can merge into: the file wins whole.
				merged = nil
			}
		}
		if merged == nil {
			merged = map[string]json.RawMessage{}
		}
		for k, v := range fromDisk {
			merged[k] = v
		}
		out, err := json.Marshal(merged)
		if err != nil {
			return fmt.Errorf("marshal merged definition: %w", err)
		}
		// Compared by content: the API server hands the definition back
		// with its keys sorted at every level, the file keeps libmxl's
		// order, and an Update for that alone wakes every watcher of the
		// spec on every observation.
		if sameJSON(flow.Spec.Definition.Raw, out) {
			return nil
		}
		flow.Spec.Definition = runtime.RawExtension{Raw: out}
		return p.Client.Update(ctx, &flow)
	})
}

// sameJSON reports whether a and b hold the same JSON value, whatever
// their key order or spacing.
func sameJSON(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}

// isMirrorTarget reports whether any MxlFlowMirror in the cluster
// names this node as the target for the given flow. Used to tell a
// producer-side flow directory (the agent should mark Origin) apart
// from a gateway-target-created mirror directory (Ready).
func (p *Publisher) isMirrorTarget(ctx context.Context, flowID string) (bool, error) {
	var mirrors mxlv1alpha1.MxlFlowMirrorList
	if err := p.Client.List(ctx, &mirrors); err != nil {
		return false, err
	}
	for i := range mirrors.Items {
		m := &mirrors.Items[i]
		if m.Ref() == p.ref(flowID) && m.Spec.TargetNode == p.NodeName {
			return true, nil
		}
	}
	return false, nil
}

// outputLookupBackoff bounds the retries of a failed redundancy set
// lookup in ClaimOrigin to under two seconds in all.
var outputLookupBackoff = wait.Backoff{Duration: 250 * time.Millisecond, Factor: 2, Steps: 4}

// ClaimOrigin records this node as the flow's Origin and starts
// renewing the Lease that says so. Idempotent: a location already
// reading Origin is left untouched, which matters because the caller
// fires once per producer attach and the shim's de-duplication is
// best effort.
//
// This is the one path that promotes a location the agent itself
// published as Ready. isMirrorTarget classifies a local copy by
// asking whether a mirror targets this node, which cannot separate a
// directory a mirror is filling from one a local producer has taken
// over -- both look identical from the API. A producer opening a
// pre-existing flow for writing is the missing evidence, and it
// arrives here from the shim rather than being inferred.
func (p *Publisher) ClaimOrigin(ctx context.Context, flowID string) error {
	l := log.FromContext(ctx).WithName("flowpublisher")

	var flow mxlv1alpha1.MxlFlow
	if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(flowID)}, &flow); err != nil {
		if apierrors.IsNotFound(err) {
			// No MxlFlow yet: the directory this producer attached to
			// is on disk, so the fanotify pass will publish it and the
			// next attach notification finds it.
			return nil
		}
		return fmt.Errorf("get MxlFlow %s: %w", flowID, err)
	}
	for _, loc := range flow.Status.Locations {
		if loc.NodeName == p.NodeName && loc.Phase == mxlv1alpha1.MxlFlowLocationOrigin {
			return nil
		}
	}
	// A redundancy set's output is claimed no more than it is published:
	// the operator takes the id over for the set once no Origin holds
	// it, and a producer attaching to the old flow's directory before
	// the object is collected would take it back from the set.
	if p.IsOutput != nil {
		// A failed lookup is not "no": claiming the id of an output
		// makes the operator refuse its set. It is retried briefly, as
		// the next chance to claim is a rescan away.
		var isOutput bool
		var err error
		backoff := outputLookupBackoff
		for {
			if isOutput, err = p.IsOutput(ctx, p.Domain, flowID); err == nil || backoff.Steps <= 1 {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(backoff.Step()):
				continue
			}
			break
		}
		if err != nil {
			return fmt.Errorf("look up redundancy set outputs for %s: %w", flowID, err)
		}
		if isOutput {
			l.Info("not claiming Origin of a redundancy set output", "flowID", flowID)
			return nil
		}
	}

	now := metav1.Now()
	if _, err := p.upsertLocation(ctx, flowID, mxlv1alpha1.MxlFlowLocationOrigin, &now, &now); err != nil {
		return err
	}
	l.Info("claimed Origin for locally attached producer", "flowID", flowID)

	if p.Lease != nil {
		if err := p.Lease.Renew(ctx, p.key(flowID)); err != nil {
			l.Error(err, "renew origin lease after claim", "flowID", flowID)
		}
	}
	return nil
}

// PublishVanished removes this node's location from the MxlFlow
// status. The MxlFlow itself is left in place -- other nodes may still
// hold a copy. A directory found back on disk by the time the entry is
// written, recreated after the event was queued, is demoted to Stale
// instead: the appearance event behind it settles it from there.
func (p *Publisher) PublishVanished(ctx context.Context, dirName string) error {
	flowID, ok := FlowIDFromDirName(dirName)
	if !ok {
		return nil
	}
	dropped, err := p.dropLocation(ctx, flowID)
	if err != nil || dropped {
		return err
	}
	return p.markStale(ctx, flowID)
}

// markStale demotes this node's location and gives up the Lease that
// says this node holds the flow. Shared by every path that finds the
// directory still on disk but not a copy a consumer can be sent to: no
// writer is attached to it, or only mxl-k8s's own. Releasing the Lease
// is half the point -- a location demoted while its Lease is still
// being renewed leaves the flow looking live to everything that reads
// the Lease instead.
func (p *Publisher) markStale(ctx context.Context, flowID string) error {
	if _, err := p.upsertLocation(ctx, flowID, mxlv1alpha1.MxlFlowLocationStale, nil, nil); err != nil {
		return err
	}
	p.releaseLease(ctx, flowID)
	return nil
}

// dropLocation removes this node's location, whatever its phase, and
// gives up the Lease. It is what a directory that is gone leaves
// behind: a location records a copy on a node, and with the directory
// gone there is none. Every reader of the locations treats a missing
// entry the way it treats a Stale one, while an entry kept for a
// directory that is gone is never written again, so a flow that once
// reached every node would list every node for as long as it exists.
//
// Only this node's agent writes its entry, and only it can see whether
// the directory exists, which is why the operator does not prune these.
//
// The directory is looked at again right before the write, and a flow
// back on disk keeps its entry: the caller decided from a listing or an
// event that may predate a new appearance, whose fresh entry this would
// otherwise remove. dropped reports whether the entry is gone.
func (p *Publisher) dropLocation(ctx context.Context, flowID string) (dropped bool, err error) {
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		dropped = false
		var obj mxlv1alpha1.MxlFlow
		if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(flowID)}, &obj); err != nil {
			if apierrors.IsNotFound(err) {
				dropped = !p.onDisk(flowID)
				return nil
			}
			return fmt.Errorf("get MxlFlow %s: %w", flowID, err)
		}
		kept := make([]mxlv1alpha1.MxlFlowLocation, 0, len(obj.Status.Locations))
		for _, loc := range obj.Status.Locations {
			if loc.NodeName != p.NodeName {
				kept = append(kept, loc)
			}
		}
		if p.onDisk(flowID) {
			return nil
		}
		dropped = true
		if len(kept) == len(obj.Status.Locations) {
			return nil
		}
		obj.Status.Locations = kept
		return p.Client.Status().Update(ctx, &obj)
	})
	if err != nil {
		return false, fmt.Errorf("remove MxlFlow %s location: %w", flowID, err)
	}
	if dropped {
		p.releaseLease(ctx, flowID)
	}
	return dropped, nil
}

// onDisk reports whether flowID's directory is in the domain as a flow,
// by the rule localFlowIDs lists them by: a placeholder is not one.
func (p *Publisher) onDisk(flowID string) bool {
	// On mxlfs a lookup of a flow directory that is gone waits for it to
	// come back, which would hold up the rest of a rescan.
	if listed, _ := mxlfs.Listed(p.DomainPath, flowID+FlowDirSuffix); !listed {
		return false
	}
	fi, err := os.Stat(filepath.Join(p.DomainPath, flowID+FlowDirSuffix))
	return err == nil && fi.IsDir() && !mxlv1alpha1.IsPlaceholder(p.DomainPath, flowID)
}

// releaseLease gives up the Origin Lease for a flow this node no
// longer serves. A failure is logged: the Lease then expires on its
// own, as it does for an agent that stops.
func (p *Publisher) releaseLease(ctx context.Context, flowID string) {
	if p.Lease == nil {
		return
	}
	if err := p.Lease.Release(ctx, p.key(flowID)); err != nil {
		log.FromContext(ctx).WithName("flowpublisher").
			Error(err, "release origin lease", "flowID", flowID)
	}
}

// ownerUID returns the uid that owns flowID's directory, or nil when it
// cannot be read. It is read from the directory and never from anything
// in it, which the owner can write.
func (p *Publisher) ownerUID(flowID string) *int64 {
	name := flowID + FlowDirSuffix
	if listed, err := mxlfs.Listed(p.DomainPath, name); err != nil || !listed {
		return nil
	}
	fi, err := os.Lstat(filepath.Join(p.DomainPath, name))
	if err != nil || !fi.IsDir() {
		return nil
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	uid := int64(st.Uid)
	return &uid
}

// upsertLocation is retried on a conflict: status.locations is read-
// modify-written by every node's agent concurrently (each node owns
// only its own slice entry, but all entries live in the same status
// subresource), so a fanotify event racing another node's write is
// routine, not exceptional. The fanotify dispatcher calls this once
// per event and only logs a returned error -- an unretried conflict
// here permanently drops the appearance/vanish it was reporting, and
// for an Origin location that is the source gateway's only signal
// that the flow's writer rotated.
// appeared carries the appearance timestamp: non-nil stamps
// AppearedAt, which is what the source gateway keys rotation
// detection on, and nil leaves whatever is already there. A Stale
// phase clears it, so the next appearance reads as a rotation.
//
// Returns the phase this node's location carries once the update
// lands, which is not always the one asked for -- see the Ready over
// Origin guard below. An absent MxlFlow, or a Stale for a node the
// flow does not list, returns the empty phase and writes nothing.
func (p *Publisher) upsertLocation(ctx context.Context, flowID string, phase mxlv1alpha1.MxlFlowLocationPhase, observed, appeared *metav1.Time) (mxlv1alpha1.MxlFlowLocationPhase, error) {
	written := phase
	var owner *int64
	if phase != mxlv1alpha1.MxlFlowLocationStale {
		owner = p.ownerUID(flowID)
	}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		written = phase
		var obj mxlv1alpha1.MxlFlow
		if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(flowID)}, &obj); err != nil {
			if apierrors.IsNotFound(err) {
				written = ""
				return nil
			}
			return fmt.Errorf("get MxlFlow %s: %w", flowID, err)
		}

		stale := phase == mxlv1alpha1.MxlFlowLocationStale
		found := false
		for i := range obj.Status.Locations {
			if obj.Status.Locations[i].NodeName == p.NodeName {
				// Ready is inferred, Origin is observed. Ready comes
				// from a mirror naming this node as its target, which
				// cannot separate a directory a mirror is filling from
				// one a local producer has since taken over; Origin
				// comes from the shim reporting that producer opening
				// the flow for writing. Letting the inference overrule
				// the observation strands the flow: the mirror outlives
				// the producer's arrival, so every re-publish demotes
				// the node again -- InitialSync does one per flow on
				// every agent start -- and the flow ends up with no
				// Origin location anywhere, which resolveSourceNode
				// cannot answer from and no consumer on any node
				// recovers from. A vanished directory still demotes:
				// Stale is observed too.
				if phase == mxlv1alpha1.MxlFlowLocationReady &&
					obj.Status.Locations[i].Phase == mxlv1alpha1.MxlFlowLocationOrigin {
					written = mxlv1alpha1.MxlFlowLocationOrigin
				} else {
					obj.Status.Locations[i].Phase = phase
				}
				obj.Status.Locations[i].OwnerUID = nil
				if written == mxlv1alpha1.MxlFlowLocationOrigin {
					obj.Status.Locations[i].OwnerUID = owner
				}
				obj.Status.Locations[i].LastObserved = observed
				switch {
				case stale:
					obj.Status.Locations[i].AppearedAt = nil
				case appeared != nil:
					obj.Status.Locations[i].AppearedAt = appeared
				}
				found = true
				break
			}
		}
		if !found {
			// Stale demotes a copy the flow lists. A node it does not
			// list has none to demote: on mxlfs, a placeholder the
			// gateway creates on a node without a copy arrives here as
			// a vanish (mxlfswatch.MarkerChanged).
			if stale {
				written = ""
				return nil
			}
			loc := mxlv1alpha1.MxlFlowLocation{
				NodeName:     p.NodeName,
				Phase:        phase,
				LastObserved: observed,
			}
			if !stale {
				loc.AppearedAt = appeared
			}
			if phase == mxlv1alpha1.MxlFlowLocationOrigin {
				loc.OwnerUID = owner
			}
			obj.Status.Locations = append(obj.Status.Locations, loc)
		}

		return p.Client.Status().Update(ctx, &obj)
	})
	if err != nil {
		return "", fmt.Errorf("update MxlFlow %s status: %w", flowID, err)
	}
	return written, nil
}

// InitialSync walks the domain directory at startup and calls
// PublishAppeared for each flow directory it finds, then retires any
// MxlFlow.status.locations entry that claims this node for a flow it
// no longer holds. Without that step a node that restarts after a
// writer pod cleaned up its flow leaves a permanent Origin entry
// behind, and downstream resolveSourceNode picks it as the source for
// a flow that no longer lives here.
func (p *Publisher) InitialSync(ctx context.Context) error {
	onDisk, err := p.localFlowIDs()
	if err != nil {
		return err
	}
	for id := range onDisk {
		if err := p.PublishAppeared(ctx, id+FlowDirSuffix); err != nil {
			log.FromContext(ctx).Error(err, "initial sync entry failed", "flowID", id)
		}
	}
	return p.retireUnheldLocations(ctx, onDisk, p.heldFlowIDs(ctx, onDisk))
}

// heldFlowIDs narrows a set of on-disk flow ids to the ones a writer
// is still attached to.
//
// Every pass that asks "what does this node hold" means this set and
// not the directory listing. A directory whose writer has gone is a
// copy no consumer can be routed to: no grain will ever be added to
// it, and libmxl will reclaim it on the next domain sweep. Treating
// the listing as the answer is what kept a producerless copy
// published, and -- once its mirror was collected and the mirror
// inference no longer applied -- published as an Origin.
func (p *Publisher) heldFlowIDs(ctx context.Context, onDisk map[string]struct{}) map[string]struct{} {
	// V(1) rather than Error: this runs once per flow on every rescan
	// and every renew tick, and a probe that cannot answer stays that
	// way -- a flow whose data file belongs to another uid reports the
	// same failure forever. The consequence is visible on the object
	// instead, as a location that stays published.
	l := log.FromContext(ctx).WithName("flowpublisher").V(1)
	held := make(map[string]struct{}, len(onDisk))
	for id := range onDisk {
		attached, err := p.writerAttached(id)
		if err != nil {
			l.Info("could not test flow for an attached writer",
				"flowID", id, "err", err.Error())
		}
		if attached {
			held[id] = struct{}{}
		}
	}
	return held
}

// ReleaseAll deletes the Lease for every flow currently on disk.
// Called from the agent's shutdown path so the operator's freshness
// check sees a NotFound (and trips OriginFresh=False via the Lease
// delete watch) the moment the pod is gracefully evicted instead of
// after the 30s renewal window elapses. Errors per flow are logged
// and the loop continues so one stuck Release does not orphan the
// rest. A nil Lease (test wiring without a manager) is a no-op.
func (p *Publisher) ReleaseAll(ctx context.Context) error {
	if p.Lease == nil {
		return nil
	}
	ids, err := p.localFlowIDs()
	if err != nil {
		return fmt.Errorf("list local flow dirs: %w", err)
	}
	l := log.FromContext(ctx).WithName("flowpublisher.release")
	for id := range ids {
		if err := p.Lease.Release(ctx, p.key(id)); err != nil {
			l.Error(err, "release lease on shutdown", "flowID", id)
		}
	}
	return nil
}

// localFlowIDs returns the set of flow IDs whose directories live
// under p.DomainPath right now.
func (p *Publisher) localFlowIDs() (map[string]struct{}, error) {
	entries, err := os.ReadDir(p.DomainPath)
	if err != nil {
		return nil, fmt.Errorf("read domain dir: %w", err)
	}
	out := map[string]struct{}{}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		id, ok := FlowIDFromDirName(e.Name())
		if !ok || mxlv1alpha1.IsPlaceholder(p.DomainPath, id) {
			continue
		}
		out[id] = struct{}{}
	}
	return out, nil
}

// retireUnheldLocations settles every location this node owns whose
// flow it no longer holds. Shared between InitialSync and
// RunLocalRescan so a missed fanotify delete and a crash-recovery cold
// start both converge on the same fix.
//
// onDisk is the set of flow directories on the node and held the subset
// a writer is still attached to. A directory that is still there with
// no writer is demoted to Stale; a location whose directory is gone is
// removed, Stale or not, which also clears the entries earlier agents
// left Stale for good.
func (p *Publisher) retireUnheldLocations(ctx context.Context, onDisk, held map[string]struct{}) error {
	var flows mxlv1alpha1.MxlFlowList
	if err := p.Client.List(ctx, &flows); err != nil {
		return fmt.Errorf("list MxlFlows: %w", err)
	}
	l := log.FromContext(ctx).WithName("flowpublisher")
	for i := range flows.Items {
		flow := &flows.Items[i]
		if flow.Spec.Domain != p.Domain {
			// Another domain's publisher owns that flow's location.
			continue
		}
		if _, present := held[flow.Spec.ID]; present {
			continue
		}
		for _, loc := range flow.Status.Locations {
			if loc.NodeName != p.NodeName {
				continue
			}
			if _, there := onDisk[flow.Spec.ID]; !there {
				if _, err := p.dropLocation(ctx, flow.Spec.ID); err != nil {
					l.Error(err, "remove vanished local location failed", "flowID", flow.Spec.ID)
				}
				break
			}
			if loc.Phase == mxlv1alpha1.MxlFlowLocationStale {
				break
			}
			// held may be seconds old by now, and a writer may have come.
			if attached, _ := p.writerAttached(flow.Spec.ID); attached {
				break
			}
			if err := p.markStale(ctx, flow.Spec.ID); err != nil {
				l.Error(err, "demote unheld local location failed", "flowID", flow.Spec.ID)
			}
			break
		}
	}
	return nil
}

// localLocationHealthy reports whether flow.status.locations carries
// a non-Stale entry for this node with an AppearedAt timestamp. A
// missing entry, a Stale phase, or a nil timestamp are all states
// that leave the source gateway's rotation detector permanently
// unable to fire: its baseline is recorded once at reader-open, and
// a nil baseline never counts as rotated no matter what arrives
// later.
func (p *Publisher) localLocationHealthy(flow *mxlv1alpha1.MxlFlow) bool {
	for _, loc := range flow.Status.Locations {
		if loc.NodeName != p.NodeName {
			continue
		}
		return loc.Phase != mxlv1alpha1.MxlFlowLocationStale && loc.AppearedAt != nil
	}
	return false
}

// producerTookOver reports a location of this node that is not Origin
// although a local producer writes the flow: a producer that opened the
// copy a mirror was filling. Nothing in the domain changes when it
// does, so no event publishes it.
func (p *Publisher) producerTookOver(ctx context.Context, locks flowlock.Locks, flow *mxlv1alpha1.MxlFlow) bool {
	for _, loc := range flow.Status.Locations {
		if loc.NodeName == p.NodeName {
			return loc.Phase != mxlv1alpha1.MxlFlowLocationOrigin && p.producerWrites(ctx, locks, flow.Spec.ID)
		}
	}
	return false
}

// promoteStaleLocalOrigins re-publishes any on-disk flow whose
// location entry for this node is unhealthy per localLocationHealthy
// -- missing, Stale, or timestamp-less -- or that a local producer
// writes while it reads other than Origin. It is the symmetric repair to
// retireUnheldLocations: that function heals a location that
// outlived its directory, this one heals a directory whose location
// never landed or got stuck, most commonly a status-update conflict
// that exhausted upsertLocation's retries, or a fanotify event lost
// before the watcher started.
//
// Gating on health (rather than unconditionally re-publishing, the
// way InitialSync does at startup) matters here: RunLocalRescan calls
// this on every tick, and an unconditional PublishAppeared would
// refresh LastObserved on already-healthy flows too, which the
// source gateway's rotation detector reads as a genuine rotation --
// producing a spurious reader reopen on every steady-state flow once
// per rescan interval.
func (p *Publisher) promoteStaleLocalOrigins(ctx context.Context, onDisk map[string]struct{}) error {
	l := log.FromContext(ctx).WithName("flowpublisher.promote")
	// One read of the node's locks for the whole pass.
	locks := p.readLocks(ctx)
	for id := range onDisk {
		var flow mxlv1alpha1.MxlFlow
		err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(id)}, &flow)
		switch {
		case apierrors.IsNotFound(err):
			// No MxlFlow yet; PublishAppeared below creates it.
		case err != nil:
			l.Error(err, "get MxlFlow for promote pass", "flowID", id)
			continue
		default:
			if p.localLocationHealthy(&flow) && !p.producerTookOver(ctx, locks, &flow) {
				continue
			}
		}
		if err := p.PublishAppeared(ctx, id+FlowDirSuffix); err != nil {
			l.Error(err, "promote stale local origin failed", "flowID", id)
		}
	}
	return nil
}

// TakeoverInterval is how often RunTakeoverWatch looks for a producer
// that opened a copy already here.
const TakeoverInterval = time.Second

// RunTakeoverWatch makes this node the Origin of a flow whose mirrored
// copy a local producer took over. Nothing in the domain changes when it
// does, so without this only the rescan finds it, and until then the
// flow can have no Origin while its mirrors stay on the producer's old
// node. Stops when ctx is done. Without a Producer to ask, as off mxlfs,
// it returns at once.
func (p *Publisher) RunTakeoverWatch(ctx context.Context, interval time.Duration) {
	if p.Producer == nil {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	settled := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			settled = p.promoteTakeovers(ctx, settled)
		}
	}
}

// promoteTakeovers is one pass of RunTakeoverWatch. settled holds the
// flows a producer wrote on the pass before, true once their location
// here read Origin, and the result is the same for this pass.
//
// A location is looked at from the second pass that finds the producer,
// and again each pass until it reads Origin, so a failed read or publish
// is retried. A flow with no location here is left to the event
// publishing it: publishing it twice restamps AppearedAt, which the
// source gateway reads as a rotation.
func (p *Publisher) promoteTakeovers(ctx context.Context, settled map[string]bool) map[string]bool {
	l := log.FromContext(ctx).WithName("flowpublisher.takeover")
	ids, err := p.localFlowIDs()
	if err != nil {
		l.Error(err, "list local flow dirs")
		return settled
	}
	locks := p.readLocks(ctx)
	next := map[string]bool{}
	for id := range ids {
		if !p.producerWrites(ctx, locks, id) {
			continue
		}
		done, seen := settled[id]
		next[id] = done
		if done || !seen {
			continue
		}
		var flow mxlv1alpha1.MxlFlow
		if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(id)}, &flow); err != nil {
			if !apierrors.IsNotFound(err) {
				l.Error(err, "get MxlFlow", "flowID", id)
			}
			continue
		}
		for _, loc := range flow.Status.Locations {
			if loc.NodeName != p.NodeName {
				continue
			}
			if loc.Phase == mxlv1alpha1.MxlFlowLocationOrigin {
				next[id] = true
			} else if err := p.PublishAppeared(ctx, id+FlowDirSuffix); err != nil {
				l.Error(err, "publish taken over copy", "flowID", id)
			}
			break
		}
	}
	return next
}

// RunRenewLoop renews the Lease for every Origin flow currently on
// disk on a fixed interval. Stops when ctx is done. A zero or
// negative interval falls back to 10s -- a third of the agent's
// default Lease duration so two missed ticks still leave the Lease
// fresh.
//
// The Origin restriction is the point of the Lease: consumers read
// RenewTime as proof that the flow's producer is still alive, and
// PublishAppeared renews only for the phase it published as Origin.
// Renewing from every node holding a copy would make the Lease say
// "this node has the flow on disk", which every mirror target also
// satisfies, and leave no signal distinguishing a live producer from
// a mirrored copy of a dead one.
func (p *Publisher) RunRenewLoop(ctx context.Context, interval time.Duration) {
	if p.Lease == nil {
		return
	}
	if interval <= 0 {
		interval = 10 * time.Second
	}
	l := log.FromContext(ctx).WithName("flowpublisher.renew")
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			ids, err := p.localFlowIDs()
			if err != nil {
				l.Error(err, "list local flow dirs")
				continue
			}
			// Renewing for a directory whose writer has detached would
			// keep the flow's liveness signal alive on a copy nothing
			// feeds, which is the one thing a Lease exists to rule out.
			ids = p.heldFlowIDs(ctx, ids)
			origins, err := p.localOrigins(ctx)
			if err != nil {
				l.Error(err, "list MxlFlows for renew pass")
				continue
			}
			for id := range ids {
				if _, ok := origins[id]; !ok {
					continue
				}
				if err := p.Lease.Renew(ctx, p.key(id)); err != nil {
					l.Error(err, "renew lease", "flowID", id)
				}
			}
		}
	}
}

// localOrigins returns the ids of every MxlFlow whose published
// location for this node is Origin.
//
// One List per tick rather than a Get per flow: the agent's client is
// uncached, and Renew already spends a Get and an Update on each flow
// it touches. A third request per flow would put a node holding a few
// hundred flows over the client's QPS limit, where client-go blocks
// rather than fails and stretches the tick past the Lease duration --
// expiring the Leases this loop exists to keep fresh.
//
// A flow the API server does not have yet is absent from the result:
// PublishAppeared creates it and renews on the same pass, so the loop
// has nothing to add before that lands.
func (p *Publisher) localOrigins(ctx context.Context) (map[string]struct{}, error) {
	var flows mxlv1alpha1.MxlFlowList
	if err := p.Client.List(ctx, &flows); err != nil {
		return nil, err
	}
	out := make(map[string]struct{}, len(flows.Items))
	for i := range flows.Items {
		f := &flows.Items[i]
		if f.Spec.Domain != p.Domain {
			continue
		}
		for _, loc := range f.Status.Locations {
			if loc.NodeName == p.NodeName {
				if loc.Phase == mxlv1alpha1.MxlFlowLocationOrigin {
					out[f.Spec.ID] = struct{}{}
				}
				break
			}
		}
	}
	return out, nil
}

// RunLocalRescan periodically re-runs the retire pass from
// InitialSync so a missed fanotify delete event does not leave a
// permanent Origin location pointing at this node.
func (p *Publisher) RunLocalRescan(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	l := log.FromContext(ctx).WithName("flowpublisher.rescan")
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			ids, err := p.localFlowIDs()
			if err != nil {
				l.Error(err, "list local flow dirs")
				continue
			}
			held := p.heldFlowIDs(ctx, ids)
			if err := p.retireUnheldLocations(ctx, ids, held); err != nil {
				l.Error(err, "retire pass failed")
			}
			if err := p.promoteStaleLocalOrigins(ctx, held); err != nil {
				l.Error(err, "promote pass failed")
			}
			if err := p.refreshLocalObservations(ctx, held); err != nil {
				l.Error(err, "observation refresh failed")
			}
		}
	}
}

// refreshLocalObservations stamps LastObserved on every flow this node
// still holds on disk once the stamp is ObservedRefresh old, so the
// field means what it says: the agent confirmed this copy at most that
// long ago.
//
// Each stamp is a full write of the MxlFlow's status, which etcd stores
// again and every watcher of MxlFlow receives. Stamped on every rescan,
// that was two writes a minute per location, the largest single source
// of MxlFlow writes, for a field nothing in the control plane reads.
// The rescan itself keeps its interval: it is what notices a copy
// appearing or vanishing and repairs a wrong phase, and the stamp is
// only spaced out.
//
// This is the whole point of splitting AppearedAt out. LastObserved
// used to double as the source gateway's rotation signal, so
// refreshing it on a healthy flow read as a producer restart and
// triggered a reader reopen once per rescan. The refresh had to be
// suppressed, which left every Ready location advertising the moment
// it was established and nothing advertising liveness at all -- a
// timestamp hours old on a flow being written to continuously.
//
// Rotation now keys on AppearedAt, which this pass never touches, so
// the refresh is inert to the gateway.
//
// Phase is left alone: promoteStaleLocalOrigins owns repairing a
// wrong one, and writing it here would race that. A location this
// node does not already claim is skipped for the same reason.
func (p *Publisher) refreshLocalObservations(ctx context.Context, onDisk map[string]struct{}) error {
	now := metav1.Now()
	every := p.ObservedRefresh
	if every <= 0 {
		every = DefaultObservedRefresh
	}
	var errs []error
	for id := range onDisk {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var flow mxlv1alpha1.MxlFlow
			if err := p.Client.Get(ctx, types.NamespacedName{Name: p.key(id)}, &flow); err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				return err
			}
			for i := range flow.Status.Locations {
				if flow.Status.Locations[i].NodeName != p.NodeName {
					continue
				}
				if flow.Status.Locations[i].Phase == mxlv1alpha1.MxlFlowLocationStale {
					return nil
				}
				if last := flow.Status.Locations[i].LastObserved; last != nil && now.Sub(last.Time) < every {
					return nil
				}
				stamp := now
				flow.Status.Locations[i].LastObserved = &stamp
				return p.Client.Status().Update(ctx, &flow)
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("refresh observation for %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}
