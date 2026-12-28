package placeholder

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/qvest-digital/go-mxl/mxl"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/flowlocks"
)

const flowID = "5fbec3b1-1b0f-417d-9059-8b94a47197ed"

const flowDef = `{"description":"placeholder test","id":"` + flowID + `",
"tags":{"urn:x-nmos:tag:grouphint/v1.0":["placeholder-test:Video"]},"format":"urn:x-nmos:format:video",
"label":"placeholder test","parents":[],"media_type":"video/v210","grain_rate":{"numerator":50,"denominator":1},
"frame_width":320,"frame_height":180,"interlace_mode":"progressive","colorspace":"BT709",
"components":[{"name":"Y","width":320,"height":180,"bit_depth":10},
{"name":"Cb","width":160,"height":180,"bit_depth":10},{"name":"Cr","width":160,"height":180,"bit_depth":10}]}`

// handles is a real libmxl domain that claims to be on mxlfs: the
// manager's logic does not depend on the filesystem, only on the claim.
type handles struct {
	dir  string
	inst *mxl.Instance
}

func (h *handles) DomainPath() string { return h.dir }
func (h *handles) OnMxlfs() bool      { return true }
func (h *handles) MXL() *mxl.Instance { return h.inst }

func newDomain(t *testing.T) *handles {
	t.Helper()
	if _, err := os.Stat("/dev/shm"); err != nil {
		t.Skip("/dev/shm not present")
	}
	dir, err := os.MkdirTemp("/dev/shm", "placeholder-test-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, "options.json"),
		[]byte(`{"urn:x-mxl:option:history_duration/v1.0": 200000000}`), 0o644))
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	return &handles{dir: dir, inst: inst}
}

func newManager(t *testing.T, h *handles, objs ...*mxlv1alpha1.MxlFlow) *Manager {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(mxlv1alpha1.AddToScheme(s))
	b := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&mxlv1alpha1.MxlFlow{})
	for _, o := range objs {
		b = b.WithObjects(o)
	}
	return &Manager{
		Client:   b.Build(),
		NodeName: "node-a",
		Domain:   func(context.Context, string) (Handles, error) { return h, nil },
	}
}

func flow(locations ...mxlv1alpha1.MxlFlowLocation) *mxlv1alpha1.MxlFlow {
	return &mxlv1alpha1.MxlFlow{
		ObjectMeta: metav1.ObjectMeta{Name: flowID},
		Spec: mxlv1alpha1.MxlFlowSpec{
			ID:         flowID,
			Definition: runtime.RawExtension{Raw: []byte(flowDef)},
		},
		Status: mxlv1alpha1.MxlFlowStatus{Locations: locations},
	}
}

// origin is the producer the MxlFlow's definition describes. A flow
// without one gets no placeholder.
var origin = mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationOrigin}

func reconcileFlow(t *testing.T, m *Manager) {
	t.Helper()
	_, err := m.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: flowID}})
	require.NoError(t, err)
}

func flowDir(h *handles) string { return filepath.Join(h.dir, flowID+".mxl-flow") }

func TestAbsentFlowGetsAPlaceholder(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationOrigin}))

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.DirExists(t, flowDir(h))
	require.True(t, IsPlaceholder(h.dir, flowID), "no marker for the placeholder")
}

func TestFlowWithALocalCopyGetsNone(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(mxlv1alpha1.MxlFlowLocation{NodeName: "node-a", Phase: mxlv1alpha1.MxlFlowLocationReady}))

	reconcileFlow(t, m)

	require.Empty(t, m.Held())
	require.NoDirExists(t, flowDir(h))
}

func TestDeletedFlowDropsItsPlaceholder(t *testing.T) {
	h := newDomain(t)
	f := flow(origin)
	m := newManager(t, h, f)
	reconcileFlow(t, m)
	require.DirExists(t, flowDir(h))

	require.NoError(t, m.Client.Delete(context.Background(), f))
	reconcileFlow(t, m)

	require.Empty(t, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID))
	require.NoDirExists(t, flowDir(h), "libmxl keeps a flow whose last writer was the placeholder")
}

func TestFilledPlaceholderLosesItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)

	m.Filled(h.dir, flowID)

	require.False(t, IsPlaceholder(h.dir, flowID))
	require.Equal(t, []string{flowID}, m.Held())
}

// A gateway that starts finds every MxlFlow without a location here,
// since the agent demoted them while no gateway wrote them, and its
// targets set up again at the same time. A target that fills a flow
// before the placeholder manager reaches it has nothing to mark filled
// and no marker to remove. The marker a placeholder held afterwards
// would then sit on the copy for as long as the mirror lives, and the
// agent never publishes the copy as a location.
// The targets of a gateway that has just started fill their flows before
// any placeholder is held, and the locations are published already. Such
// a copy carries no marker, and its ring has to outlive its mirror all
// the same: a reader left on it is served by the next mirror.
func TestFlowATargetFilledFirstKeepsItsRing(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin, mxlv1alpha1.MxlFlowLocation{NodeName: "node-a", Phase: mxlv1alpha1.MxlFlowLocationReady}))
	w, _, err := h.inst.NewWriter(flowDef)
	require.NoError(t, err, "the target's writer")
	m.Filled(h.dir, flowID)
	ring := func() uint64 {
		fi, err := os.Stat(filepath.Join(h.dir, flowID+".mxl-flow", "data"))
		require.NoError(t, err)
		return fi.Sys().(*syscall.Stat_t).Ino
	}
	before := ring()

	m.holdUnheld(context.Background(), logr.Discard())

	require.Equal(t, []string{flowID}, m.Held())
	require.Empty(t, m.unheld())
	require.False(t, IsPlaceholder(h.dir, flowID), "a copy a target fills carries no marker")

	require.NoError(t, w.Close())
	m.Unfilled(h.dir, flowID)
	require.True(t, IsPlaceholder(h.dir, flowID))
	require.Equal(t, before, ring())
}

// A target that opened the flow in its new geometry and gives up while the
// copy is being held leaves a placeholder, whose marker the retiring of the
// one before must not take: the agent would read it as a copy for good.
func TestFilledCopyGivenUpWhileHeldKeepsItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	def := strings.Replace(flowDef, `"frame_width":320`, `"frame_width":640`, 1)
	var f mxlv1alpha1.MxlFlow
	name := types.NamespacedName{Name: flowID}
	require.NoError(t, m.Client.Get(context.Background(), name, &f))
	f.Spec.Definition.Raw = []byte(def)
	require.NoError(t, m.Client.Update(context.Background(), &f))
	fh := &fillingHandles{handles: h}
	m.Domain = func(context.Context, string) (Handles, error) {
		w, _, err := h.inst.NewWriter(def)
		require.NoError(t, err)
		m.Filled(h.dir, flowID)
		fh.fill = func() {
			m.Unfilled(h.dir, flowID)
			_ = w.Close()
		}
		return fh, nil
	}

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// fillingHandles fills the flow, as a target does, while the manager
// creates the placeholder: after the marker is written and before the
// entry is held.
type fillingHandles struct {
	*handles
	fill func()
}

func (h *fillingHandles) MXL() *mxl.Instance {
	if h.fill != nil {
		h.fill()
		h.fill = nil
	}
	return h.handles.MXL()
}

func TestFlowATargetFillsWhileItsPlaceholderIsCreatedLosesTheMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	fh := &fillingHandles{handles: h}
	fh.fill = func() { m.Filled(h.dir, flowID) }
	m.Domain = func(context.Context, string) (Handles, error) { return fh, nil }

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID), "the placeholder is held as the filled copy it is")
	m.Unfilled(h.dir, flowID)
	require.True(t, IsPlaceholder(h.dir, flowID), "and becomes a placeholder again once its mirror goes")
}

// A target whose fill begins and ends while the placeholder is being
// created removed the marker and found nothing held to mark again. The
// placeholder held afterwards is one nothing fills, and without its
// marker the agent would publish the gateway's writer as a local
// producer's flow.
func TestAFillThatEndsWhileThePlaceholderIsCreatedLeavesItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	fh := &fillingHandles{handles: h}
	fh.fill = func() {
		m.Filled(h.dir, flowID)
		m.Unfilled(h.dir, flowID)
	}
	m.Domain = func(context.Context, string) (Handles, error) { return fh, nil }

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// Targets filling and letting go of the flow while its placeholder is
// created, as a target rebuilding against a restarted gateway does,
// leave the marker as the last of them left it: none fills the flow,
// so it is a placeholder.
func TestFillsRacingThePlaceholderSettleItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	done := make(chan struct{})
	fh := &fillingHandles{handles: h}
	fh.fill = func() {
		go func() {
			defer close(done)
			for range 500 {
				m.Filled(h.dir, flowID)
				m.Unfilled(h.dir, flowID)
			}
		}()
	}
	m.Domain = func(context.Context, string) (Handles, error) { return fh, nil }

	reconcileFlow(t, m)
	<-done

	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// Two mirrors of one flow into this node fill it both. The first going
// leaves a copy the second still feeds.
func TestASecondFillOutlastsTheFirst(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	m.Filled(h.dir, flowID)
	m.Filled(h.dir, flowID)

	m.Unfilled(h.dir, flowID)
	require.False(t, IsPlaceholder(h.dir, flowID), "the second mirror still fills the flow")

	m.Unfilled(h.dir, flowID)
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// Flow ids are matched without regard to case, as Unfilled and Retire
// match them.
func TestFilledMatchesTheFlowIDInAnyCase(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)

	m.Filled(h.dir, strings.ToUpper(flowID))
	require.False(t, IsPlaceholder(h.dir, flowID))

	m.Unfilled(h.dir, flowID)
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// A fill ends with its mirror. The flow is absent here again and gets a
// placeholder like any other.
func TestFlowWhoseFillEndedGetsAPlaceholderAgain(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	m.Filled(h.dir, flowID)
	m.Unfilled(h.dir, flowID)

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// lockShared holds a shared flock on path from another process, as a
// producer's libmxl writer does on a flow's data file.
func lockShared(t *testing.T, path string) {
	t.Helper()
	cmd := exec.Command("flock", "--shared", path, "sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Skipf("flock(1) not available: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	time.Sleep(200 * time.Millisecond)
}

func TestLocalWriterWins(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	var stopped []string
	m.LocalWriter = func(domain, id string) { stopped = append(stopped, id) }
	reconcileFlow(t, m)

	lockShared(t, filepath.Join(flowDir(h), "data"))
	m.CheckLocalWriters(logr.Discard())

	require.Equal(t, []string{flowID}, stopped, "whatever filled the flow was not stopped first")
	require.Empty(t, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID))
	require.DirExists(t, flowDir(h), "giving the flow up to the local writer removed it")
}

// The local-writer check runs every Period, and every mirror filling or
// releasing a placeholder takes m.mu. A placeholder whose directory went
// under its writer is not looked up, and no writer is counted under
// m.mu: on mxlfs a lookup of a flow that is not there waits for it to
// come back, and under m.mu every mirror would wait with it.
func TestLocalWriterCheckLooksUpOnlyListedFlowsOutsideTheLock(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	var looked []string
	saved := foreignWriters
	t.Cleanup(func() { foreignWriters = saved })
	foreignWriters = func(path string) (int, error) {
		looked = append(looked, path)
		if !m.mu.TryLock() {
			t.Error("writers counted under m.mu")
		} else {
			m.mu.Unlock()
		}
		return saved(path)
	}

	m.CheckLocalWriters(logr.Discard())
	require.Equal(t, []string{filepath.Join(flowDir(h), "data")}, looked)

	looked = nil
	require.NoError(t, os.Rename(flowDir(h), filepath.Join(h.dir, ".gone")))
	m.CheckLocalWriters(logr.Discard())
	require.Empty(t, looked, "a flow the listing did not return was looked up by name")
	require.Equal(t, []string{flowID}, m.Held())
}

// A held placeholder's flock is advisory and does not keep its
// directory. A directory that went is not looked up by name, which on
// mxlfs waits for it to come back under the lock every Reconcile takes:
// the placeholder is retired and created again.
func TestHeldPlaceholderWhoseDirectoryWentIsNotLookedUp(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	require.NoError(t, os.Rename(flowDir(h), filepath.Join(h.dir, ".gone")))
	saved := foreignWriters
	t.Cleanup(func() { foreignWriters = saved })
	foreignWriters = func(path string) (int, error) {
		if _, err := os.Stat(filepath.Dir(path)); os.IsNotExist(err) {
			t.Errorf("looked up %s, which does not exist", path)
		}
		return saved(path)
	}

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.DirExists(t, flowDir(h), "the placeholder was not created again")
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// A placeholder replaced while the local-writer check counted the old
// one's writers is not the one a local writer took over, and stays.
func TestLocalWriterCheckKeepsAPlaceholderReplacedWhileCounting(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	var stopped []string
	m.LocalWriter = func(domain, id string) { stopped = append(stopped, id) }
	replacement := &entry{domain: h.dir, id: flowID, writer: &fakeWriter{}}
	saved := foreignWriters
	t.Cleanup(func() { foreignWriters = saved })
	foreignWriters = func(string) (int, error) {
		m.mu.Lock()
		old := m.held[flowID]
		m.held[flowID] = replacement
		m.mu.Unlock()
		_ = old.writer.Close()
		return 1, nil
	}

	m.CheckLocalWriters(logr.Discard())

	require.Same(t, replacement, m.held[flowID], "the replacement was given up")
	require.Empty(t, stopped, "LocalWriter was called for the replacement")
	w := replacement.writer.(*fakeWriter)
	require.False(t, w.detached || w.closed, "the replacement's writer was released")
	require.True(t, IsPlaceholder(h.dir, flowID), "the replacement's marker was removed")
}

func TestFlowAProcessHereWritesGetsNoPlaceholder(t *testing.T) {
	h := newDomain(t)
	require.NoError(t, os.MkdirAll(flowDir(h), 0o755))
	data := filepath.Join(flowDir(h), "data")
	require.NoError(t, os.WriteFile(data, nil, 0o644))
	lockShared(t, data)
	m := newManager(t, h, flow(origin))

	reconcileFlow(t, m)

	require.Empty(t, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID))
}

// On mxlfs a path walk into a flow that does not exist waits for it and
// posts it as wanted under the walker's pid; the agent then mirrors the
// flow here for the gateway, which reads nothing. Deciding that a flow
// is absent must not look the flow up.
func TestAbsentFlowIsNotLookedUp(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationOrigin}))
	saved := foreignWriters
	t.Cleanup(func() { foreignWriters = saved })
	foreignWriters = func(path string) (int, error) {
		if _, err := os.Stat(filepath.Dir(path)); os.IsNotExist(err) {
			t.Errorf("looked up %s, which does not exist", path)
		}
		return saved(path)
	}

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
}

// A mirror filling a placeholder makes it a copy; the mirror going must
// make it a placeholder again. The gateway's writer still holds it, and
// without the marker the agent reads that writer as a local producer
// and the node claims Origin of a flow nothing here produces.
func TestUnfilledPlaceholderGetsItsMarkerBack(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationOrigin}))
	reconcileFlow(t, m)
	m.Filled(h.dir, flowID)
	require.False(t, IsPlaceholder(h.dir, flowID))

	m.Unfilled(h.dir, flowID)

	require.True(t, IsPlaceholder(h.dir, flowID))
	require.Equal(t, []string{flowID}, m.Held())
}

// A flow a local writer took over is not a placeholder at all; a
// mirror going later must not mark it as one.
func TestUnfilledLeavesATakenOverFlowAlone(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h)
	m.Unfilled(h.dir, flowID)
	require.False(t, IsPlaceholder(h.dir, flowID))
}

// larger is flowDef at twice the size: another ring layout.
var larger = strings.NewReplacer("320", "640", "180", "360", "160", "320").Replace(flowDef)

func onDiskWidth(t *testing.T, h *handles) any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(flowDir(h), "flow_def.json"))
	require.NoError(t, err)
	var def map[string]any
	require.NoError(t, json.Unmarshal(raw, &def))
	return def["frame_width"]
}

func setDefinition(t *testing.T, m *Manager, def string) {
	t.Helper()
	var f mxlv1alpha1.MxlFlow
	require.NoError(t, m.Client.Get(context.Background(), types.NamespacedName{Name: flowID}, &f))
	f.Spec.Definition = runtime.RawExtension{Raw: []byte(def)}
	require.NoError(t, m.Client.Update(context.Background(), &f))
}

func setLocations(t *testing.T, m *Manager, locs ...mxlv1alpha1.MxlFlowLocation) {
	t.Helper()
	var f mxlv1alpha1.MxlFlow
	require.NoError(t, m.Client.Get(context.Background(), types.NamespacedName{Name: flowID}, &f))
	f.Status.Locations = locs
	require.NoError(t, m.Client.Status().Update(context.Background(), &f))
}

// A flow nothing produces has no geometry anyone vouches for: the next
// producer may bring another one, and libmxl would hand it a
// placeholder of the old one as its own.
func TestFlowWithoutAnOriginGetsNoPlaceholder(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationStale}))

	reconcileFlow(t, m)

	require.Empty(t, m.Held())
	require.NoDirExists(t, flowDir(h))
}

func TestPlaceholderGoesWithItsOrigin(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	require.DirExists(t, flowDir(h))

	setLocations(t, m, mxlv1alpha1.MxlFlowLocation{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationStale})
	reconcileFlow(t, m)

	require.Empty(t, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID))
	require.NoDirExists(t, flowDir(h), "a producer starting here would open the old placeholder as its flow")
}

func TestPlaceholderOfAnotherGeometryIsReplaced(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	require.EqualValues(t, 320, onDiskWidth(t, h))

	setDefinition(t, m, larger)
	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
	require.EqualValues(t, 640, onDiskWidth(t, h), "the placeholder kept the geometry the flow no longer has")
}

// The agent must find the marker at every point of a replacement, or
// it reads the old directory, or the new placeholder's writer, as a
// producer's flow.
func TestReplacedPlaceholderKeepsItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	setDefinition(t, m, larger)
	var marked []bool
	m.Domain = func(context.Context, string) (Handles, error) {
		marked = append(marked, IsPlaceholder(h.dir, flowID))
		return h, nil
	}

	reconcileFlow(t, m)

	require.Equal(t, []bool{true}, marked, "the marker went before the new placeholder was held")
	require.True(t, IsPlaceholder(h.dir, flowID))
	require.EqualValues(t, 640, onDiskWidth(t, h))
}

// A replacement that cannot complete leaves no marker behind.
func TestFailedReplacementRemovesTheMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	setDefinition(t, m, larger)
	m.Domain = func(context.Context, string) (Handles, error) { return nil, errors.New("domain gone") }

	_, err := m.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: flowID}})

	require.Error(t, err)
	require.Empty(t, m.Held())
	require.False(t, IsPlaceholder(h.dir, flowID))
}

// A producer that opened the placeholder writes into it: only giving it
// up to the producer is left, which CheckLocalWriters does.
func TestPlaceholderAProducerOpenedIsNotReplaced(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	lockShared(t, filepath.Join(flowDir(h), "data"))

	setDefinition(t, m, larger)
	reconcileFlow(t, m)

	require.EqualValues(t, 320, onDiskWidth(t, h))
	require.Equal(t, []string{flowID}, m.Held())
}

// A mirror's copy is not replaced under it. Once the mirror goes, the
// periodic pass retires it.
func TestFilledPlaceholderIsReplacedOnceReleased(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	m.Period = 10 * time.Millisecond
	reconcileFlow(t, m)
	m.Filled(h.dir, flowID)

	setDefinition(t, m, larger)
	reconcileFlow(t, m)
	require.EqualValues(t, 320, onDiskWidth(t, h), "a filled placeholder was replaced under its mirror")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = m.Start(ctx) }()
	defer func() { cancel(); <-done }()
	m.Unfilled(h.dir, flowID)

	require.Eventually(t, func() bool {
		raw, err := os.ReadFile(filepath.Join(flowDir(h), "flow_def.json"))
		return err == nil && strings.Contains(string(raw), `"frame_width":640`)
	}, 5*time.Second, 10*time.Millisecond, "the released placeholder kept its old geometry")
	require.True(t, IsPlaceholder(h.dir, flowID))
}

// A directory nothing holds, left by a copy of the old geometry, is not
// opened as the placeholder: libmxl would keep its layout.
func TestLeftoverOfAnotherGeometryIsReplaced(t *testing.T) {
	h := newDomain(t)
	require.NoError(t, os.MkdirAll(flowDir(h), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(flowDir(h), "flow_def.json"), []byte(flowDef), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(flowDir(h), "data"), nil, 0o644))
	m := newManager(t, h, flow(origin))
	setDefinition(t, m, larger)

	reconcileFlow(t, m)

	require.Equal(t, []string{flowID}, m.Held())
	require.EqualValues(t, 640, onDiskWidth(t, h))
}

// A mirror replacing a directory of another geometry releases the
// placeholder held there, filled or not.
func TestRetireReleasesThePlaceholder(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	m.Filled(h.dir, flowID)

	m.Retire(h.dir, strings.ToUpper(flowID))

	require.Empty(t, m.Held())
	require.NoDirExists(t, flowDir(h))
}

// leaveBehind leaves in h what a gateway that shuts down leaves of its
// placeholder: the directory and its marker, with no writer.
func leaveBehind(t *testing.T, h *handles) {
	t.Helper()
	old := newManager(t, h, flow(origin))
	reconcileFlow(t, old)
	shutDown(t, old)
	require.True(t, IsPlaceholder(h.dir, flowID))
}

func writeMarker(t *testing.T, h *handles, id string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(h.dir, MarkerDir), 0o755))
	require.NoError(t, os.WriteFile(MarkerPath(h.dir, id), nil, 0o644))
}

// Between a new gateway opening the domain and its first reconcile of
// the flow, the directory the previous gateway left keeps its marker.
// Without it the agent reads the directory as a local copy and mirrors
// nothing into it, and a consumer opening the flow maps a ring nothing
// fills.
func TestOpeningADomainKeepsTheMarkersLeftBehind(t *testing.T) {
	h := newDomain(t)
	leaveBehind(t, h)
	m := newManager(t, h, flow(origin))
	// The window is the time before the placeholder is held again, so the
	// marker is read when the first pass asks for the domain to hold it:
	// read after the pass, it has been written again either way.
	var atReconcile []bool
	domain := m.Domain
	m.Domain = func(ctx context.Context, name string) (Handles, error) {
		atReconcile = append(atReconcile, IsPlaceholder(h.dir, flowID))
		return domain(ctx, name)
	}

	m.DomainOpened(h.dir)
	require.True(t, IsPlaceholder(h.dir, flowID), "the marker went before the placeholder was held again")

	require.True(t, m.sweep(context.Background(), logr.Discard()))
	require.Equal(t, []bool{true}, atReconcile, "the marker went before the first pass held the placeholder again")
	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID), "the first pass cleared the marker of a placeholder it holds")
}

// A marker the first pass does not hold again goes: left in place it
// would keep a copy or a local writer's flow under that id from ever
// becoming a location.
func TestFirstPassClearsTheMarkersNothingHolds(t *testing.T) {
	h := newDomain(t)
	leaveBehind(t, h)
	const gone = "0f5d3a52-58a3-4f0e-9a4b-2c1f0d6e7b81"
	writeMarker(t, h, gone)
	// The flow has a copy here now, so it gets no placeholder.
	m := newManager(t, h, flow(origin, mxlv1alpha1.MxlFlowLocation{NodeName: "node-a", Phase: mxlv1alpha1.MxlFlowLocationReady}))
	m.DomainOpened(h.dir)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = m.Start(ctx) }()
	defer func() { cancel(); <-done }()

	require.Eventually(t, func() bool {
		return !IsPlaceholder(h.dir, flowID) && !IsPlaceholder(h.dir, gone)
	}, 5*time.Second, 10*time.Millisecond, "a marker nothing holds outlived the first pass")
	require.Empty(t, m.Held())
}

// The first pass can fail to open a domain for a flow in it, which then
// holds nothing until its retry. Opened afterwards -- by a mirror, or
// because it is ready here -- the domain still keeps the marker the
// previous gateway left until a pass has held that placeholder again:
// cleared on open, the directory read as a local copy in between, which
// is the window the first pass exists to close.
func TestADomainOpenedAfterAFailedFirstPassKeepsItsMarkers(t *testing.T) {
	h := newDomain(t)
	leaveBehind(t, h)
	m := newManager(t, h, flow(origin))
	domain := m.Domain
	m.Domain = func(context.Context, string) (Handles, error) { return nil, errors.New("not mounted yet") }
	require.True(t, m.sweep(context.Background(), logr.Discard()))
	require.Empty(t, m.Held())

	m.Domain = domain
	m.DomainOpened(h.dir)
	require.True(t, IsPlaceholder(h.dir, flowID), "the marker went on open, before any pass held the placeholder again")

	require.True(t, m.unjudged(), "no pass is due for the domain opened late")
	require.True(t, m.sweep(context.Background(), logr.Discard()))
	require.Equal(t, []string{flowID}, m.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
	require.False(t, m.unjudged())
}

// A domain opened while a pass is reconciling may have had a flow
// reconciled before the open, whose placeholder that pass therefore did
// not hold. Its markers wait for the next pass rather than being judged at
// the end of this one.
func TestADomainOpenedDuringAPassWaitsForTheNext(t *testing.T) {
	h := newDomain(t)
	other := newDomain(t)
	writeMarker(t, other, flowID)
	m := newManager(t, h, flow(origin))
	domain := m.Domain
	m.Domain = func(ctx context.Context, name string) (Handles, error) {
		m.DomainOpened(other.dir)
		return domain(ctx, name)
	}

	require.True(t, m.sweep(context.Background(), logr.Discard()))
	require.True(t, IsPlaceholder(other.dir, flowID), "a domain opened during the pass was judged by it")
	require.True(t, m.unjudged())

	m.Domain = domain
	require.True(t, m.sweep(context.Background(), logr.Discard()))
	require.False(t, IsPlaceholder(other.dir, flowID), "the next pass left a marker nothing holds")
}

// A domain first opened after the first pass holds no placeholder of
// this gateway yet, so every marker in it that the next pass does not
// hold again is left over, and Start runs that pass.
func TestADomainOpenedAfterTheFirstPassIsJudgedByTheNext(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h)
	m.Period = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = m.Start(ctx) }()
	defer func() { cancel(); <-done }()
	require.Eventually(t, func() bool { return !m.unjudged() }, 5*time.Second, 10*time.Millisecond)

	writeMarker(t, h, flowID)
	m.DomainOpened(h.dir)

	require.Eventually(t, func() bool { return !IsPlaceholder(h.dir, flowID) },
		5*time.Second, 10*time.Millisecond, "a marker nothing holds outlived the pass after its domain opened")
}

func TestSameGeometry(t *testing.T) {
	relabelled := strings.Replace(flowDef, `"label":"placeholder test"`, `"label":"renamed"`, 1)
	require.True(t, SameGeometry([]byte(flowDef), []byte(relabelled)), "a label is no part of the ring")
	require.False(t, SameGeometry([]byte(flowDef), []byte(larger)))
	require.False(t, SameGeometry([]byte(flowDef), []byte(strings.Replace(flowDef, `"numerator":50`, `"numerator":25`, 1))))
	require.False(t, SameGeometry([]byte(flowDef), []byte("not json")))
}

// flowNamed is flow under another id: its own MxlFlow and directory.
func flowNamed(id string, locations ...mxlv1alpha1.MxlFlowLocation) *mxlv1alpha1.MxlFlow {
	f := flow(locations...)
	f.Name = id
	f.Spec.ID = id
	f.Spec.Definition = runtime.RawExtension{Raw: []byte(strings.ReplaceAll(flowDef, flowID, id))}
	return f
}

// shutDown runs m until its context ends, as the manager does on
// SIGTERM, and reports how long it took to return.
func shutDown(t *testing.T, m *Manager) time.Duration {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = m.Start(ctx) }()
	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("Start did not return after its context ended")
	}
	return time.Since(start)
}

func inode(t *testing.T, path string) uint64 {
	t.Helper()
	var st syscall.Stat_t
	require.NoError(t, syscall.Stat(path, &st))
	return st.Ino
}

// A reader on the node holds the placeholder's flow open. A restarting
// gateway that deleted it took the flow from under the reader, and the
// next gateway's placeholder was another flow the reader had to find
// again.
func TestShutdownLeavesPlaceholdersToTheNextGateway(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	data := filepath.Join(flowDir(h), "data")
	before := inode(t, data)

	shutDown(t, m)

	require.Empty(t, m.Held())
	require.DirExists(t, flowDir(h), "the shutdown deleted the placeholder")

	next := newManager(t, h, flow(origin))
	reconcileFlow(t, next)
	require.Equal(t, []string{flowID}, next.Held())
	require.True(t, IsPlaceholder(h.dir, flowID))
	require.Equal(t, before, inode(t, data), "the next gateway holds another flow than the one left")
}

// Until the next gateway is up, the agent decides from the directory
// alone. One with a flow definition and no marker it takes for a local
// copy: a consumer opening it would get no mirror and read a ring
// nothing fills. With the marker the open asks for a mirror, as it does
// on a placeholder that is held.
func TestPlaceholderLeftOnShutdownKeepsItsMarker(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)

	shutDown(t, m)

	require.FileExists(t, filepath.Join(flowDir(h), "flow_def.json"))
	require.True(t, IsPlaceholder(h.dir, flowID), "the shutdown left the directory looking like a local copy")
}

type fakeWriter struct {
	detach           error
	closed, detached bool
}

func (w *fakeWriter) Close() error  { w.closed = true; return nil }
func (w *fakeWriter) Detach() error { w.detached = true; return w.detach }

// A writer whose data file could not be guarded refuses Detach and
// would stay attached through the shutdown: the flow would look written
// to the next gateway and to libmxl's garbage collection until the
// process is gone.
func TestShutdownReleasesAWriterThatCannotDetach(t *testing.T) {
	m := newManager(t, nil)
	unguarded := &fakeWriter{detach: mxl.ErrNoFlowGuard}
	guarded := &fakeWriter{}
	m.held = map[string]*entry{
		"unguarded": {domain: t.TempDir(), id: flowID, writer: unguarded},
		"guarded":   {domain: t.TempDir(), id: flowID, writer: guarded},
	}

	shutDown(t, m)

	require.True(t, unguarded.closed, "a writer that cannot detach was not released")
	require.True(t, guarded.detached)
	require.False(t, guarded.closed, "a guarded writer was offered for deletion")
}

// What a shutdown leaves is a flow without a writer, which libmxl's
// garbage collection reclaims should no gateway hold it again.
func TestPlaceholderLeftOnShutdownIsCollectable(t *testing.T) {
	h := newDomain(t)
	m := newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	data := filepath.Join(flowDir(h), "data")

	shutDown(t, m)

	require.DirExists(t, flowDir(h), "the shutdown deleted the placeholder")
	n, err := flowlocks.Writers(data)
	require.NoError(t, err)
	require.Zero(t, n, "the shutdown left a writer attached to the placeholder")
	require.NoError(t, h.inst.GarbageCollect())
	require.NoDirExists(t, flowDir(h), "garbage collection kept the flow the shutdown left")
}

// mxlfsWaits reports whether the mxlfs at dir is mounted with a wait=
// for missing flows.
func mxlfsWaits(t *testing.T, dir string) bool {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/mounts")
	require.NoError(t, err)
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) >= 4 && f[1] == filepath.Clean(dir) && f[2] == "mxlfs" {
			for _, o := range strings.Split(f[3], ",") {
				if strings.HasPrefix(o, "wait=") && o != "wait=0" {
					return true
				}
			}
		}
	}
	return false
}

// TestShutdownIsQuickOnMxlfs needs a writable mxlfs mounted with wait=
// at MXLFS_TEST_DIR; it is skipped otherwise. Deleting a discrete
// flow's placeholder there waited the mount's wait out in libmxl, one
// placeholder after the other, so a gateway holding a dozen outlasted
// its termination grace period and was killed.
func TestShutdownIsQuickOnMxlfs(t *testing.T) {
	dir := os.Getenv("MXLFS_TEST_DIR")
	if dir == "" {
		t.Skip("MXLFS_TEST_DIR not set")
	}
	if !mxlfsWaits(t, dir) {
		t.Skipf("%s is no mxlfs mounted with wait=", dir)
	}
	domain, err := os.MkdirTemp(dir, "placeholder-test-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(domain) })
	require.NoError(t, os.WriteFile(filepath.Join(domain, "options.json"),
		[]byte(`{"urn:x-mxl:option:history_duration/v1.0": 200000000}`), 0o644))
	inst, err := mxl.NewInstance(domain, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	h := &handles{dir: domain, inst: inst}

	ids := []string{flowID,
		"5fbec3b1-1b0f-417d-9059-8b94a47197e1",
		"5fbec3b1-1b0f-417d-9059-8b94a47197e2",
		"5fbec3b1-1b0f-417d-9059-8b94a47197e3"}
	var flows []*mxlv1alpha1.MxlFlow
	for _, id := range ids {
		flows = append(flows, flowNamed(id, origin))
	}
	m := newManager(t, h, flows...)
	for _, id := range ids {
		_, err := m.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: id}})
		require.NoError(t, err)
	}
	require.Len(t, m.Held(), len(ids))

	took := shutDown(t, m)

	require.Less(t, took, 2*time.Second, "giving %d placeholders up took %s", len(ids), took)
}
