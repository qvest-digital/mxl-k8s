package mirror

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/qvest-digital/go-mxl/fabrics"
	"github.com/qvest-digital/go-mxl/mxl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/instance"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/placeholder"
)

const sharedFlowAudioID = "8c3e0b5f-6a1d-4f2e-b7c9-1d4a2e6f8b03"

// producerHints are hints above libmxl's 10 ms default at 48 kHz, the
// case where a copy with the defaults has entries too small for the
// source's batches.
var producerHints = placeholder.Hints{Sync: 960, Commit: 480}

func hintsDomain(t *testing.T) (string, *mxl.Instance) {
	t.Helper()
	dir := t.TempDir()
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	// What openWriter sets aside is removed in the background, and the
	// removal of the test's directory fails on one of another uid.
	t.Cleanup(func() {
		assert.Eventually(t, func() bool {
			left, err := filepath.Glob(filepath.Join(dir, ".mxl-tmp-aside-*"))
			return err == nil && len(left) == 0
		}, 5*time.Second, time.Millisecond, "a directory set aside was not removed")
	})
	return dir, inst
}

// leftover leaves def in dir created with options, as a placeholder or
// an earlier target of another gateway leaves it, and returns the
// writer when hold is set.
func leftover(t *testing.T, dir, def, options string, hold bool) *mxl.Writer {
	t.Helper()
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	w, created, err := inst.NewWriterOpts(def, options)
	require.NoError(t, err)
	require.True(t, created)
	if hold {
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	require.NoError(t, w.Detach())
	return nil
}

func syncCommit(w *mxl.Writer) placeholder.Hints {
	c := w.Config().Common
	return placeholder.Hints{Sync: c.MaxSyncBatchSizeHint, Commit: c.MaxCommitBatchSizeHint}
}

// libmxl keeps the hints of a flow's creator, and libmxl-fabrics sizes
// an audio target's bounce-buffer entries from them, so the target's
// copy has to be created with the origin's.
func TestOpenWriter_CreatesTheCopyWithTheOriginsHints(t *testing.T) {
	dir, inst := hintsDomain(t)
	retired := false
	w, _, err := openWriter(inst, dir, sharedFlowAudioDef, producerHints, 1000, func(string, string) { retired = true })
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	assert.Equal(t, producerHints, syncCommit(w))
	assert.False(t, retired, "a fresh copy was not created with the hints at once")
}

func TestOpenWriter_NoHintsKeepsLibmxlDefaults(t *testing.T) {
	dir, inst := hintsDomain(t)
	w, _, err := openWriter(inst, dir, sharedFlowAudioDef, placeholder.Hints{}, 1000, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	assert.Equal(t, placeholder.Hints{Sync: 480, Commit: 480}, syncCommit(w))
}

// An audio flow already there with the defaults would be opened as it
// is; nothing holds it, so it is created anew, after a placeholder held
// there is retired.
func TestOpenWriter_RecreatesAnAudioFlowWithOtherHints(t *testing.T) {
	dir, inst := hintsDomain(t)
	leftover(t, dir, sharedFlowAudioDef, "", false)

	var retired []string
	w, _, err := openWriter(inst, dir, sharedFlowAudioDef, producerHints, 1000, func(domain, id string) {
		retired = append(retired, domain+"|"+id)
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	assert.Equal(t, producerHints, syncCommit(w))
	assert.Equal(t, []string{dir + "|" + sharedFlowAudioID}, retired)
}

// A copy given to its producer's uid is opened, replaced and removed
// again. The test shows that only without CAP_DAC_OVERRIDE, as the
// gateway runs.
func TestOpenWriter_ReopensACopyItGaveAway(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to give a flow away")
	}
	dir, inst := hintsDomain(t)
	leftover(t, dir, sharedFlowAudioDef, "", false)
	in := targetOpenInputs{flowDef: sharedFlowAudioDef, owner: 1000}
	id, _ := flowIDFromDef(sharedFlowAudioDef)
	flow := filepath.Join(dir, id+".mxl-flow")
	for _, hints := range []placeholder.Hints{{}, producerHints} {
		in.give(dir)
		info, err := os.Stat(filepath.Join(flow, "data"))
		require.NoError(t, err)
		require.EqualValues(t, 1000, info.Sys().(*syscall.Stat_t).Uid)
		require.Equal(t, os.FileMode(0o644), info.Mode().Perm())

		w, _, err := openWriter(inst, dir, sharedFlowAudioDef, hints, 1000, nil)
		require.NoError(t, err)
		require.False(t, hints.Differ(w.Config()))
		require.NoError(t, w.Detach())
	}
	marker := filepath.Join(flow, "marker")
	require.NoError(t, os.WriteFile(marker, nil, 0o644))
	in.give(dir)
	w, _, err := openWriter(inst, dir, sharedFlowAudioDef, producerHints, 1001, nil)
	require.NoError(t, err)
	require.NoError(t, w.Detach())
	require.NoFileExists(t, marker, "adopted another uid's directory")
	in.give(dir)
	require.NoError(t, osReclaimFS{}.RemoveAll(flow))
	require.NoDirExists(t, flow)
}

// The target of a producer that stopped is opened again while the flow has
// no Origin, so no owner is known. The copy stays the producer's: it can
// start on this node next, and could not write a copy of the gateway's.
func TestOpenTarget_KeepsTheOwnerOfACopyWithoutAnOrigin(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to give a flow away")
	}
	h := shmHandles(t)
	leftover(t, h.DomainPath(), sharedFlowAudioDef, "", true)
	refused := errors.New("no fabric here")
	r := &TargetReconciler{
		Domains: &instance.Set{Primary: h},
		openFabricSideFn: func(*mxl.Writer, fabrics.Provider, string) (*fabrics.Target, *fabrics.TargetInfo, string, error) {
			return nil, nil, "", refused
		},
	}
	origin := func(uid int64) *mxlv1alpha1.MxlFlow {
		return &mxlv1alpha1.MxlFlow{Status: mxlv1alpha1.MxlFlowStatus{Locations: []mxlv1alpha1.MxlFlowLocation{
			{NodeName: "node-b", Phase: mxlv1alpha1.MxlFlowLocationOrigin, OwnerUID: ptr.To(uid)},
		}}}
	}
	// A producer that runs as root is a known owner, not a missing one.
	for _, tc := range []struct {
		flow *mxlv1alpha1.MxlFlow
		want uint32
	}{{origin(1000), 1000}, {&mxlv1alpha1.MxlFlow{}, 1000}, {origin(0), 0}, {&mxlv1alpha1.MxlFlow{}, 0}} {
		in := targetOpenInputs{flowDef: sharedFlowAudioDef, owner: placeholder.OwnerOf(tc.flow)}
		_, err := r.openTarget(types.NamespacedName{Namespace: "ns1", Name: "m1"}, "", in)
		require.ErrorIs(t, err, refused)
		dir := filepath.Join(h.DomainPath(), sharedFlowAudioID+flowDirSuffix)
		for _, path := range []string{dir, filepath.Join(dir, "data")} {
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, tc.want, info.Sys().(*syscall.Stat_t).Uid, path)
		}
	}
}

func TestOpenWriter_LeavesAFlowAnotherWriterHolds(t *testing.T) {
	dir, inst := hintsDomain(t)
	leftover(t, dir, sharedFlowAudioDef, "", true)

	_, _, err := openWriter(inst, dir, sharedFlowAudioDef, producerHints, 1000, nil)
	require.ErrorIs(t, err, errOtherHints)
	assert.DirExists(t, filepath.Join(dir, sharedFlowAudioID+".mxl-flow"))
}

// A grain flow's hint sizes nothing on the fabric side, so a copy with
// other hints is opened as it is.
func TestOpenWriter_OpensAVideoFlowWithOtherHintsAsItIs(t *testing.T) {
	dir, inst := hintsDomain(t)
	leftover(t, dir, sharedFlowVideoDef, `{"maxSyncBatchSizeHint":540,"maxCommitBatchSizeHint":540}`, false)

	w, _, err := openWriter(inst, dir, sharedFlowVideoDef, placeholder.Hints{Sync: 1080, Commit: 1080}, 1000, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	assert.Equal(t, placeholder.Hints{Sync: 540, Commit: 540}, syncCommit(w))
}

// A live audio target whose origin came back with other hints has
// entries sized for the old ones; it is closed and opened again, on
// any domain. One whose MxlFlow publishes no hints stays.
func TestReconcile_ReplacesALiveAudioTargetWithOtherHints(t *testing.T) {
	live := mxl.FlowConfig{Common: mxl.CommonFlowConfig{Format: mxl.FormatAudio, MaxSyncBatchSizeHint: 480, MaxCommitBatchSizeHint: 480}}
	for _, tc := range []struct {
		name      string
		published mxlv1alpha1.MxlFlowStatus
		replaced  bool
	}{
		{"same hints", mxlv1alpha1.MxlFlowStatus{MaxSyncBatchSizeHint: 480, MaxCommitBatchSizeHint: 480}, false},
		{"no hints published", mxlv1alpha1.MxlFlowStatus{}, false},
		{"other hints", mxlv1alpha1.MxlFlowStatus{MaxSyncBatchSizeHint: 960, MaxCommitBatchSizeHint: 480}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scheme := newSourceTestScheme(t)
			key := types.NamespacedName{Namespace: "ns1", Name: "m1"}
			mirror := mirrorWithTargetFinalizer(key.Name, key.Namespace, "node-a", sharedFlowAudioID,
				mxlv1alpha1.MxlFlowMirrorStatus{Phase: mxlv1alpha1.MxlFlowMirrorReady, TargetInfoHash: descriptorHash("info-1")})
			mirror.Spec.Provider = mxlv1alpha1.ProviderTCP
			flow := &mxlv1alpha1.MxlFlow{
				ObjectMeta: metav1.ObjectMeta{Name: sharedFlowAudioID},
				Spec:       mxlv1alpha1.MxlFlowSpec{ID: sharedFlowAudioID, Definition: runtime.RawExtension{Raw: []byte(sharedFlowAudioDef)}},
				Status:     tc.published,
			}
			c := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&mxlv1alpha1.MxlFlowMirror{}, &mxlv1alpha1.MxlFlow{}).
				WithObjects(withDescriptors(mirror, flow, heartbeatLease(key, mxlv1alpha1.MirrorSideTarget, "node-a", time.Now()))...).Build()
			opened := 0
			r := &TargetReconciler{
				Client: c, Scheme: scheme, NodeName: "node-a", DegradedAfter: time.Hour,
				targets: map[types.NamespacedName]*targetEntry{
					key: {def: sharedFlowAudioDef, cfg: live, provider: fabrics.ProviderTCP},
				},
				attempts: attemptTable[targetOpenInputs]{},
				openTargetFn: func(types.NamespacedName, string, fabrics.Provider) (*targetEntry, error) {
					opened++
					return nil, errOtherHints
				},
			}

			_, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
			require.NoError(t, err)

			if tc.replaced {
				assert.NotContains(t, r.targets, key, "the target sized for the old hints is still live")
				assert.Equal(t, 1, opened)
			} else {
				assert.Contains(t, r.targets, key)
				assert.Zero(t, opened)
			}
		})
	}
}

// libmxl rejects a sync hint that is not a multiple of the commit hint,
// so the target never passes such a pair: the copy takes the sync hint,
// which sizes its entries, and libmxl's default commit hint.
func TestOpenWriter_AMismatchedPairOpensWithTheSyncHint(t *testing.T) {
	dir, inst := hintsDomain(t)
	flow := &mxlv1alpha1.MxlFlow{Status: mxlv1alpha1.MxlFlowStatus{MaxSyncBatchSizeHint: 960, MaxCommitBatchSizeHint: 400}}
	w, _, err := openWriter(inst, dir, sharedFlowAudioDef, placeholder.HintsOf(flow), 1000, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	assert.Equal(t, placeholder.Hints{Sync: 960, Commit: 480}, syncCommit(w))

	_, other := hintsDomain(t)
	_, _, err = other.NewWriterOpts(sharedFlowAudioDef, `{"maxSyncBatchSizeHint":960,"maxCommitBatchSizeHint":400}`)
	require.Error(t, err, "libmxl takes the pair after all; the guard is unneeded")
}
