// Package placeholder keeps, on an mxlfs domain, a flow directory for
// every MxlFlow that has no copy on this node, so every pod on the node
// sees the whole domain.
//
// A placeholder is an ordinary libmxl flow the gateway creates and holds
// open as a writer. The gateway allocates lazily on mxlfs, so its ring
// takes no memory until a mirror fills it. Holding it open keeps libmxl's
// garbage collection away, and a marker file under MarkerDir tells the
// agent and the exporter that the directory is a placeholder rather than
// a copy.
//
// A placeholder stops being one in one of two ways. A mirror fills it, and
// the target reconciler calls Filled. Or a process on this node opens it
// as a writer, a producer whose flow happened to be absent here: the
// local writer wins, and the gateway gives the flow up to it. A
// placeholder belongs to the uid the flow has on its origin node, so
// that producer can open it.
//
// libmxl opens a flow that exists instead of creating it, whatever
// geometry it was asked for, so a placeholder of a geometry the flow no
// longer has would be taken over as it is, by a mirror or by a producer.
// A placeholder is therefore held only while the flow has an Origin, the
// producer whose geometry the MxlFlow describes, and one whose geometry
// no longer matches the MxlFlow is replaced. The same holds for the
// batch size hints of an audio flow, which libmxl also keeps from the
// flow's creator; see Hints.
package placeholder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/qvest-digital/go-mxl/mxl"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/qvest-digital/mxl-k8s/api/mxlfs"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/flowlocks"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/instance"
)

// MarkerDir is the directory in a domain that holds the placeholder
// markers; see mxlv1alpha1.PlaceholderMarkerDir.
const MarkerDir = mxlv1alpha1.PlaceholderMarkerDir

// MarkerPath is the marker of flow id in domain.
func MarkerPath(domain, id string) string { return mxlv1alpha1.PlaceholderMarker(domain, id) }

// IsPlaceholder reports whether flow id in domain is a placeholder.
func IsPlaceholder(domain, id string) bool { return mxlv1alpha1.IsPlaceholder(domain, id) }

// Handles is what the manager needs of an open domain.
type Handles interface {
	DomainPath() string
	OnMxlfs() bool
	MXL() *mxl.Instance
}

// Manager reconciles MxlFlows into placeholders.
type Manager struct {
	Client   ctrl.Client
	NodeName string
	// Domain opens the domain an MxlFlow's spec.domain names.
	Domain func(ctx context.Context, name string) (Handles, error)
	// Period is how often held placeholders are checked for a local
	// writer and against their MxlFlow.
	Period time.Duration
	// LocalWriter is called before a placeholder is given up to a local
	// writer, so whatever fills the flow stops first.
	LocalWriter func(domain, id string)

	rmu  sync.Mutex // one Reconcile at a time: the controller's and Start's
	mu   sync.Mutex
	held map[string]*entry // by MxlFlow name
	// fills counts the targets here filling each flow, by domain and
	// id, whether or not a placeholder was held for it when they did.
	// Two mirrors of one flow into this node fill it both.
	fills map[fillKey]int
	// swept is set once Start's first pass has run; opened are the
	// domains opened since the last pass, whose markers the next pass
	// judges.
	swept  bool
	opened []string
}

type fillKey struct{ domain, id string }

func keyOf(domain, id string) fillKey { return fillKey{domain, strings.ToLower(id)} }

// filling reports whether a target here fills flow id in domain.
func (m *Manager) filling(domain, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fills[keyOf(domain, id)] > 0
}

// fillingAny reports whether a target here fills flow id in any domain.
func (m *Manager) fillingAny(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.fills {
		if k.id == strings.ToLower(id) {
			return true
		}
	}
	return false
}

// unheld returns the ids of the flows a target here fills that no
// placeholder is held for.
func (m *Manager) unheld() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	held := map[fillKey]bool{}
	for _, e := range m.held {
		held[keyOf(e.domain, e.id)] = true
	}
	ids := map[string]bool{}
	for k := range m.fills {
		if !held[k] {
			ids[k.id] = true
		}
	}
	return ids
}

// holdUnheld holds the copies targets here fill that are not held yet.
// The location such a copy publishes can precede this gateway, so no
// change of its MxlFlow need come to do it.
func (m *Manager) holdUnheld(ctx context.Context, l logr.Logger) {
	ids := m.unheld()
	if len(ids) == 0 {
		return
	}
	var flows mxlv1alpha1.MxlFlowList
	if err := m.Client.List(ctx, &flows); err != nil {
		l.Error(err, "list MxlFlows to hold filled copies")
		return
	}
	for _, f := range flows.Items {
		if !ids[strings.ToLower(f.Spec.ID)] {
			continue
		}
		if _, err := m.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: f.Name}}); err != nil {
			l.Error(err, "hold filled copy", "flow", f.Name)
		}
	}
}

type entry struct {
	domain string // directory
	id     string
	writer flowWriter
	cfg    mxl.FlowConfig // the flow as the writer opened it
	filled bool
}

// flowWriter is the part of an mxl.Writer a placeholder uses; tests
// replace it.
type flowWriter interface {
	Close() error
	Detach() error
}

func (m *Manager) dataPath(e *entry) string {
	return filepath.Join(e.domain, e.id+".mxl-flow", "data")
}

// geometryKeys are the definition keys a flow's ring is laid out from.
var geometryKeys = []string{"format", "media_type", "grain_rate", "sample_rate", "frame_width", "frame_height",
	"interlace_mode", "components", "channel_count", "bit_depth"}

// SameGeometry reports whether two flow definitions describe rings of
// one layout. A definition that is no JSON object matches none.
func SameGeometry(a, b []byte) bool {
	var x, y map[string]any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	for _, k := range geometryKeys {
		if !reflect.DeepEqual(x[k], y[k]) {
			return false
		}
	}
	return true
}

// Hints are the batch size hints of a flow's origin, as its MxlFlow
// publishes them. libmxl takes a flow's hints from the options of the
// writer that creates it, so a copy carries the origin's only when it
// is created with them; the zero value is "not published yet".
type Hints struct {
	Sync, Commit uint32
}

// HintsOf is the hints flow publishes. libmxl rejects a sync hint that
// is not a multiple of the commit hint, so a commit hint that does not
// divide the sync hint is dropped and the copy takes the sync hint
// alone, which is the one its bounce-buffer entries are sized from.
func HintsOf(flow *mxlv1alpha1.MxlFlow) Hints {
	s := flow.Status
	if s.MaxSyncBatchSizeHint <= 0 {
		return Hints{}
	}
	h := Hints{Sync: uint32(s.MaxSyncBatchSizeHint)}
	if c := uint32(s.MaxCommitBatchSizeHint); c > 0 && h.Sync%c == 0 {
		h.Commit = c
	}
	return h
}

// Options is the libmxl writer options that create a flow with h, or
// "" for the zero value, which leaves libmxl's defaults. A zero commit
// hint is left to libmxl's default.
func (h Hints) Options() string {
	switch {
	case h.Sync == 0:
		return ""
	case h.Commit == 0:
		return fmt.Sprintf(`{"maxSyncBatchSizeHint":%d}`, h.Sync)
	}
	return fmt.Sprintf(`{"maxSyncBatchSizeHint":%d,"maxCommitBatchSizeHint":%d}`, h.Sync, h.Commit)
}

// Differ reports whether a continuous flow configured as cfg holds other
// hints than h. libmxl-fabrics sizes a continuous target's bounce-buffer
// entries from its flow's sync hint, so such a copy has to be created
// anew; the hint of any other flow sizes nothing on the fabric side.
// The zero value differs from nothing.
func (h Hints) Differ(cfg mxl.FlowConfig) bool {
	if h.Sync == 0 || cfg.Common.Format != mxl.FormatAudio {
		return false
	}
	return cfg.Common.MaxSyncBatchSizeHint != h.Sync || h.Commit != 0 && cfg.Common.MaxCommitBatchSizeHint != h.Commit
}

// Reconcile creates, replaces or drops the placeholder of one MxlFlow.
func (m *Manager) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	m.rmu.Lock()
	defer m.rmu.Unlock()
	l := log.FromContext(ctx).WithValues("flow", req.Name)
	var flow mxlv1alpha1.MxlFlow
	if err := m.Client.Get(ctx, req.NamespacedName, &flow); err != nil {
		if apierrors.IsNotFound(err) {
			m.drop(l, req.Name)
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}
	if !flow.DeletionTimestamp.IsZero() {
		m.drop(l, req.Name)
		return reconcile.Result{}, nil
	}

	m.mu.Lock()
	e := m.held[req.Name]
	var filled bool
	if e != nil {
		filled = e.filled
	}
	m.mu.Unlock()
	// The marker of a placeholder being replaced stays until the new one
	// is held. The agent reads the marker, the definition and the writers
	// in separate steps, and a gap between the two placeholders lets it
	// take the old geometry for a producer's flow. A replacement that is
	// not completed removes it.
	var retired string
	defer func() {
		if retired != "" {
			_ = os.Remove(retired)
		}
	}()
	if e != nil {
		// A placeholder a mirror fills is that mirror's copy until it goes.
		if filled {
			m.give(l, e, &flow)
			return reconcile.Result{}, nil
		}
		// The writer's flock is advisory and does not keep the directory:
		// the target reclaim removes one only other processes' locks keep.
		// One that went is retired and created again without a lookup of
		// its name, which on mxlfs waits for the flow to come back.
		listed, err := mxlfs.Listed(e.domain, e.id+".mxl-flow")
		if err != nil {
			return reconcile.Result{}, err
		}
		if listed {
			moved, err := Foreign(e.domain, e.id, OwnerOf(&flow))
			if errors.Is(err, errLocalWriter) {
				return reconcile.Result{}, nil
			} else if err != nil {
				return reconcile.Result{}, err
			}
			def, err := ReadDefinition(filepath.Dir(m.dataPath(e)))
			if err == nil && hasOrigin(&flow) && SameGeometry(def, flow.Spec.Definition.Raw) && !HintsOf(&flow).Differ(e.cfg) &&
				!moved {
				m.give(l, e, &flow)
				return reconcile.Result{}, nil
			}
			// One a producer here opened is the producer's:
			// CheckLocalWriters gives it up.
			if !moved {
				if n, err := foreignWriters(m.dataPath(e)); err != nil || n > 0 {
					return reconcile.Result{}, err
				}
			}
		}
		l.Info("retiring placeholder", "origin", hasOrigin(&flow), "domain", e.domain)
		if old := m.release(l, req.Name); old != nil {
			retired = MarkerPath(old.domain, old.id)
		}
	}
	if m.hasLocation(&flow) && !m.fillingAny(flow.Spec.ID) || len(flow.Spec.Definition.Raw) == 0 || !hasOrigin(&flow) {
		return reconcile.Result{}, nil
	}

	h, err := m.Domain(ctx, flow.Spec.Domain)
	if err != nil {
		return reconcile.Result{}, err
	}
	if !h.OnMxlfs() {
		return reconcile.Result{}, nil
	}
	domain := h.DomainPath()
	e = &entry{domain: domain, id: flow.Spec.ID}

	// A flow a target here already fills is a copy, not absent: the
	// location it publishes can lag the target by however long the
	// agent takes. It is held as one, without a marker: the agent and the
	// exporter would take a marked copy for no copy at all, for as long
	// as the mirror lives.
	if m.filling(domain, e.id) {
		err := m.holdFilled(l, h, req.Name, e, &flow)
		// hold settled the marker of one that is held.
		if e.writer != nil && retired == MarkerPath(domain, e.id) {
			retired = ""
		}
		return reconcile.Result{}, err
	}
	if m.hasLocation(&flow) {
		return reconcile.Result{}, nil
	}

	// A flow some process here already writes is not absent. Whether it
	// exists at all is read from the directory: a path walk into a
	// missing flow on mxlfs waits for it and posts it as wanted, under
	// the gateway's pid, which the agent would mirror.
	exists, err := mxlfs.Listed(domain, e.id+".mxl-flow")
	if err != nil {
		return reconcile.Result{}, err
	}
	if exists {
		foreign, err := Foreign(domain, e.id, OwnerOf(&flow))
		if errors.Is(err, errLocalWriter) {
			return reconcile.Result{}, nil
		} else if err != nil {
			return reconcile.Result{}, err
		}
		if !foreign {
			if _, err := TakeBack(domain, e.id, OwnerOf(&flow)); errors.Is(err, errLocalWriter) {
				return reconcile.Result{}, nil
			} else if err != nil {
				return reconcile.Result{}, err
			}
			if n, err := foreignWriters(m.dataPath(e)); err != nil || n > 0 {
				return reconcile.Result{}, err
			}
		}
		// libmxl would open a directory of another geometry as it is. One
		// nothing holds is a leftover and goes; one a mirror here still
		// writes is tried again once it is released.
		dir := filepath.Dir(m.dataPath(e))
		if def, err := ReadDefinition(dir); foreign || err != nil || !SameGeometry(def, flow.Spec.Definition.Raw) {
			if !foreign {
				if n, err := writers(m.dataPath(e)); err != nil || n > 0 {
					return reconcile.Result{RequeueAfter: m.period()}, err
				}
			}
			if err := SetAside(domain, e.id); err != nil {
				return reconcile.Result{}, err
			}
			l.Info("removed a leftover copy of another geometry or owner", "domain", domain)
		}
	}
	if err := os.MkdirAll(filepath.Join(domain, MarkerDir), 0o755); err != nil {
		return reconcile.Result{}, err
	}
	// The marker goes first, so the agent never sees the directory
	// without it.
	if err := os.WriteFile(MarkerPath(domain, e.id), nil, 0o644); err != nil {
		return reconcile.Result{}, err
	}
	inst := h.MXL()
	if inst == nil {
		_ = os.Remove(MarkerPath(domain, e.id))
		return reconcile.Result{}, errors.New("mxl instance closed")
	}
	// With the origin's hints, so a mirror filling the placeholder finds
	// the flow as it would create it. A leftover is opened with the hints
	// it has; one with other hints that nothing else holds is created anew.
	hints := HintsOf(&flow)
	w, created, err := inst.NewWriterOpts(string(flow.Spec.Definition.Raw), hints.Options())
	if err == nil && !created && hints.Differ(w.Config()) {
		// The close deletes the flow when no other writer holds it, and a
		// lookup of the deleted flow would wait for it to come back.
		_ = w.Close()
		listed, werr := mxlfs.Listed(domain, e.id+".mxl-flow")
		if werr != nil {
			_ = os.Remove(MarkerPath(domain, e.id))
			return reconcile.Result{}, werr
		}
		if listed {
			n, werr := writers(m.dataPath(e))
			if werr != nil || n > 0 {
				_ = os.Remove(MarkerPath(domain, e.id))
				return reconcile.Result{RequeueAfter: m.period()}, werr
			}
			if err := SetAside(domain, e.id); err != nil {
				_ = os.Remove(MarkerPath(domain, e.id))
				return reconcile.Result{}, err
			}
		}
		w, created, err = inst.NewWriterOpts(string(flow.Spec.Definition.Raw), hints.Options())
	}
	if err != nil {
		_ = os.Remove(MarkerPath(domain, e.id))
		return reconcile.Result{}, fmt.Errorf("create placeholder: %w", err)
	}
	e.writer, e.cfg = w, w.Config()
	m.give(l, e, &flow)
	filled = m.hold(req.Name, e)
	if retired == MarkerPath(domain, e.id) {
		retired = ""
	}
	l.Info("holding placeholder", "domain", domain, "created", created, "filled", filled)
	return reconcile.Result{}, nil
}

// holdFilled holds the copy a target here fills as the placeholder it
// becomes once its mirror goes. A target that filled the flow before any
// placeholder was held, as those of a gateway that has just started do,
// is otherwise its only writer: libmxl then removes the ring with it, and
// a reader left on the ring cannot be served by a later mirror.
func (m *Manager) holdFilled(l logr.Logger, h Handles, name string, e *entry, flow *mxlv1alpha1.MxlFlow) error {
	if listed, err := mxlfs.Listed(e.domain, e.id+".mxl-flow"); err != nil || !listed {
		return err
	}
	// One of another geometry or owner is the target's to replace.
	def, err := ReadDefinition(filepath.Dir(m.dataPath(e)))
	if err != nil || !SameGeometry(def, flow.Spec.Definition.Raw) {
		return err
	}
	if foreign, err := Foreign(e.domain, e.id, OwnerOf(flow)); errors.Is(err, errLocalWriter) || foreign {
		return nil
	} else if err != nil {
		return err
	}
	inst := h.MXL()
	if inst == nil {
		return errors.New("mxl instance closed")
	}
	// For the marker the copy gets once its mirror goes.
	if err := os.MkdirAll(filepath.Join(e.domain, MarkerDir), 0o755); err != nil {
		return err
	}
	if _, err := TakeBack(e.domain, e.id, OwnerOf(flow)); errors.Is(err, errLocalWriter) {
		return nil
	} else if err != nil {
		return err
	}
	defer m.give(l, e, flow)
	w, created, err := inst.NewWriterOpts(string(flow.Spec.Definition.Raw), HintsOf(flow).Options())
	if err != nil {
		return fmt.Errorf("hold filled copy: %w", err)
	}
	e.writer, e.cfg = w, w.Config()
	l.Info("holding a mirror's copy", "domain", e.domain, "created", created, "filled", m.hold(name, e))
	return nil
}

// hold records e as held and reports whether a target fills it.
func (m *Manager) hold(name string, e *entry) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held == nil {
		m.held = make(map[string]*entry)
	}
	m.held[name] = e
	// A target that filled the flow while this placeholder was being
	// created found none to mark filled, and removed the marker or found
	// it not written yet; one whose fill also ended found none to mark
	// again. The marker is settled here, under the lock Filled and
	// Unfilled change it under, so neither lands between the decision
	// and the file. The I/O under the lock is one file in the marker
	// directory, never a lookup of a flow name, so nothing in it waits on
	// mxlfs.
	e.filled = m.fills[keyOf(e.domain, e.id)] > 0
	if e.filled {
		_ = os.Remove(MarkerPath(e.domain, e.id))
	} else {
		_ = os.WriteFile(MarkerPath(e.domain, e.id), nil, 0o644)
	}
	return e.filled
}

// DomainOpened is called with every domain the gateway opens. A
// gateway that exits leaves its placeholders and their markers behind,
// and a marker nothing holds any more would make the agent and the
// exporter take that directory for a placeholder for good: a copy or a
// local writer's flow under that id would never become a location. So
// the markers this gateway does not hold go, but only once a pass has
// reconciled every MxlFlow with the domain open and held again what is
// still absent here. Clearing them on open instead leaves a placeholder
// directory without its marker until its flow is reconciled, which the
// agent reads as a local copy: it mirrors nothing into it, and a
// consumer opening the flow then maps a ring nothing fills.
//
// That holds for a domain opened after the first pass too. The pass may
// have failed to open it for a flow in it, which then holds nothing
// until its retry; a domain opened later by a mirror or once it is ready
// here is therefore judged by the next pass, not on the spot, and keeps
// its stale markers for up to one Period. While the MxlFlows cannot be
// listed for that pass, the stale markers stay.
//
// DomainOpened runs under the instance set's lock and only queues the
// domain: the pass opens domains through the same set.
func (m *Manager) DomainOpened(domain string) {
	m.mu.Lock()
	m.opened = append(m.opened, domain)
	m.mu.Unlock()
}

// sweep reconciles every MxlFlow, then clears the markers of every
// domain opened since the last pass that no held placeholder accounts
// for. It reports whether the MxlFlows could be listed.
func (m *Manager) sweep(ctx context.Context, l logr.Logger) bool {
	var flows mxlv1alpha1.MxlFlowList
	if err := m.Client.List(ctx, &flows); err != nil {
		l.Error(err, "list MxlFlows for the first placeholder pass")
		return false
	}
	// Only the domains already open when the reconciles start are judged:
	// one opened while they run may have a flow reconciled before its open,
	// whose placeholder is not held yet. It waits for the next pass.
	m.mu.Lock()
	judged := len(m.opened)
	m.mu.Unlock()
	for _, f := range flows.Items {
		if _, err := m.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: f.Name}}); err != nil {
			l.Error(err, "reconcile placeholder", "flow", f.Name)
		}
	}
	// No Reconcile writes a marker while the markers are judged.
	m.rmu.Lock()
	defer m.rmu.Unlock()
	m.mu.Lock()
	domains := m.opened[:judged:judged]
	m.opened, m.swept = m.opened[judged:], true
	m.mu.Unlock()
	for _, d := range domains {
		if err := m.clearStaleMarkers(d); err != nil {
			l.Error(err, "clear stale placeholder markers", "domain", d)
		}
	}
	return true
}

// clearStaleMarkers removes every marker in domain but those of the
// placeholders this manager holds and no mirror fills.
func (m *Manager) clearStaleMarkers(domain string) error {
	dir := filepath.Join(domain, MarkerDir)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	m.mu.Lock()
	keep := make(map[string]bool)
	for _, e := range m.held {
		if e.domain == domain && !e.filled {
			keep[e.id] = true
		}
	}
	m.mu.Unlock()
	for _, e := range entries {
		if keep[e.Name()] {
			continue
		}
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// foreignWriters is flowlocks.ForeignWriters and writers
// flowlocks.Writers; tests replace them.
var (
	foreignWriters = flowlocks.ForeignWriters
	writers        = flowlocks.Writers
)

// hasOrigin reports whether a producer publishes the flow, which is what
// makes the MxlFlow's definition the geometry it is written in.
// give makes the placeholder e the origin's owner's. One that stays the
// gateway's still serves readers.
func (m *Manager) give(l logr.Logger, e *entry, flow *mxlv1alpha1.MxlFlow) {
	if err := GiveTo(e.domain, e.id, OwnerOf(flow)); err != nil {
		l.Error(err, "the producer cannot take the placeholder over", "domain", e.domain)
	}
}

func hasOrigin(flow *mxlv1alpha1.MxlFlow) bool {
	for _, loc := range flow.Status.Locations {
		if loc.Phase == mxlv1alpha1.MxlFlowLocationOrigin {
			return true
		}
	}
	return false
}

// hasLocation reports whether the flow has a copy on this node already.
func (m *Manager) hasLocation(flow *mxlv1alpha1.MxlFlow) bool {
	for _, loc := range flow.Status.Locations {
		if loc.NodeName == m.NodeName && loc.Phase != mxlv1alpha1.MxlFlowLocationStale {
			return true
		}
	}
	return false
}

// drop releases a placeholder and removes its marker.
func (m *Manager) drop(l logr.Logger, name string) {
	if e := m.release(l, name); e != nil {
		_ = os.Remove(MarkerPath(e.domain, e.id))
	}
}

// release closes a placeholder's writer and keeps its marker. libmxl
// removes the flow when this was its last writer.
func (m *Manager) release(l logr.Logger, name string) *entry {
	m.mu.Lock()
	e := m.held[name]
	delete(m.held, name)
	m.mu.Unlock()
	if e == nil {
		return nil
	}
	_ = Close(e.writer, e.domain, e.id)
	l.Info("dropped placeholder", "domain", e.domain)
	return e
}

// leaveAll gives every placeholder up on shutdown and leaves its
// directory and its marker in place, as a crash does. A reader on the
// node keeps the flow it opened, a consumer opening the flow before the
// next gateway is up still finds a placeholder and asks for a mirror,
// and the next gateway holds the same directory again, clearing the
// markers it does not hold (see DomainOpened).
//
// Deleting the directories instead is no use to a process that is
// exiting.
func (m *Manager) leaveAll(l logr.Logger) {
	m.mu.Lock()
	held := m.held
	m.held = nil
	m.mu.Unlock()
	for name, e := range held {
		// A writer whose data file could not be guarded when it was
		// created cannot be kept from deleting the flow; it is
		// released all the same.
		if err := e.writer.Detach(); errors.Is(err, mxl.ErrNoFlowGuard) {
			_ = Close(e.writer, e.domain, e.id)
		}
		l.Info("left placeholder", "flow", name, "domain", e.domain)
	}
}

// Retire releases the placeholder of flow id in domain, filled or not,
// for a mirror that has to replace a directory of another geometry.
func (m *Manager) Retire(domain, id string) {
	m.mu.Lock()
	var name string
	for n, e := range m.held {
		if e.domain == domain && strings.EqualFold(e.id, id) {
			name = n
		}
	}
	m.mu.Unlock()
	if name != "" {
		m.drop(log.Log.WithName("placeholder"), name)
	}
}

// Filled marks the placeholder of flow id in domain as a mirror's copy:
// the marker goes, so the agent publishes the directory as a location.
// The fill is remembered until its Unfilled, so a placeholder the
// manager would hold for the flow later, or is holding right now, is
// not marked as one. Every Filled is ended by exactly one Unfilled.
func (m *Manager) Filled(domain, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fills == nil {
		m.fills = make(map[fillKey]int)
	}
	m.fills[keyOf(domain, id)]++
	// The marker is named by the id the placeholder was held under.
	for _, e := range m.held {
		if e.domain == domain && strings.EqualFold(e.id, id) {
			e.filled = true
			_ = os.Remove(MarkerPath(domain, e.id))
		}
	}
	_ = os.Remove(MarkerPath(domain, id))
}

// Unfilled turns a placeholder whose mirror is gone back into one: the
// marker returns, so the agent stops publishing the directory as a
// location. Its ring keeps what the mirror wrote, which nothing reads
// until the next mirror fills it. Without this the gateway's writer,
// still holding the placeholder, made the directory look like a local
// producer's and the node claimed Origin.
//
// A flow another target here still fills stays a copy.
func (m *Manager) Unfilled(domain, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(domain, id)
	if m.fills[k] > 1 {
		m.fills[k]--
		return
	}
	delete(m.fills, k)
	for _, e := range m.held {
		if e.domain == domain && strings.EqualFold(e.id, id) && e.filled {
			e.filled = false
			_ = os.WriteFile(MarkerPath(domain, e.id), nil, 0o644)
		}
	}
}

// CheckLocalWriters gives up every held placeholder some other process
// on this node has opened as a writer: the local writer wins.
func (m *Manager) CheckLocalWriters(l logr.Logger) {
	// Counted outside m.mu, which every mirror filling or releasing a
	// placeholder takes, and only for a flow the domain lists: the
	// directory can go under the placeholder's writer, and on mxlfs a
	// lookup of a flow that is not there waits for it to come back.
	m.mu.Lock()
	held := maps.Clone(m.held)
	m.mu.Unlock()
	var taken []string
	for name, e := range held {
		if ok, err := mxlfs.Listed(e.domain, e.id+".mxl-flow"); err != nil || !ok {
			continue
		}
		if n, err := foreignWriters(m.dataPath(e)); err == nil && n > 0 {
			taken = append(taken, name)
		}
	}
	for _, name := range taken {
		m.mu.Lock()
		e := m.held[name]
		// A placeholder replaced since it was counted is not the one a
		// local writer took over.
		if e != held[name] {
			m.mu.Unlock()
			continue
		}
		delete(m.held, name)
		m.mu.Unlock()
		if m.LocalWriter != nil {
			m.LocalWriter(e.domain, e.id)
		}
		// Detach, not Close: the flow is the local writer's now.
		_ = e.writer.Detach()
		_ = os.Remove(MarkerPath(e.domain, e.id))
		l.Info("local writer took over placeholder", "flow", name, "domain", e.domain)
	}
}

func (m *Manager) period() time.Duration {
	if m.Period <= 0 {
		return time.Second
	}
	return m.Period
}

// Start reconciles every MxlFlow and clears the markers left by a
// previous gateway (see DomainOpened), then runs the local-writer check
// every Period until ctx ends, with another such pass whenever a domain
// was opened since the last, then gives every placeholder up. Each
// pass also reconciles every held placeholder again: one a mirror
// released is retired then if its flow lost its Origin or changed
// geometry while the mirror held it. A copy a target fills that is not
// held yet is held then too; see holdFilled.
func (m *Manager) Start(ctx context.Context) error {
	l := log.FromContext(ctx).WithName("placeholder")
	t := time.NewTicker(m.period())
	defer t.Stop()
	m.sweep(ctx, l)
	for {
		select {
		case <-ctx.Done():
			m.leaveAll(l)
			return nil
		case <-t.C:
			if m.unjudged() {
				m.sweep(ctx, l)
			}
			m.CheckLocalWriters(l)
			m.holdUnheld(ctx, l)
			for _, name := range m.Held() {
				if _, err := m.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}}); err != nil {
					l.Error(err, "reconcile held placeholder", "flow", name)
				}
			}
		}
	}
}

// unjudged reports whether a pass is due: the first one has not
// succeeded, or a domain was opened since the last.
func (m *Manager) unjudged() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.swept || len(m.opened) > 0
}

// Held reports the MxlFlow names this manager holds placeholders for.
func (m *Manager) Held() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := make([]string, 0, len(m.held))
	for name := range m.held {
		names = append(names, name)
	}
	return names
}

// FromSet adapts an instance.Set to the Domain func.
func FromSet(s *instance.Set) func(ctx context.Context, name string) (Handles, error) {
	return func(ctx context.Context, name string) (Handles, error) {
		h, err := s.For(ctx, name)
		if err != nil {
			return nil, err
		}
		return h, nil
	}
}
