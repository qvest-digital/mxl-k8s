package mirror

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/qvest-digital/go-mxl/fabrics"
	"github.com/qvest-digital/go-mxl/mxl"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// linkRunning reports whether a mirror's transfer loop is still
// running. The fixture's loops are stand-ins that only wait for their
// context, so a test can tell a running loop from a stopped one without
// linking libmxl.
func linkRunning(l *sourceLink) bool {
	select {
	case <-l.done:
		return false
	default:
		return true
	}
}

// fanoutMirror is one MxlFlowMirror of flowID sourced from node-a,
// carrying its own target node, provider and published target info.
func fanoutMirror(name, flowID, targetNode, targetInfo string, provider mxlv1alpha1.MxlFabricsProvider) *mxlv1alpha1.MxlFlowMirror {
	return &mxlv1alpha1.MxlFlowMirror{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  "ns1",
			Finalizers: []string{SourceFinalizerName},
		},
		Spec: mxlv1alpha1.MxlFlowMirrorSpec{
			FlowID:     flowID,
			SourceNode: "node-a",
			TargetNode: targetNode,
			Provider:   provider,
		},
		Status: mxlv1alpha1.MxlFlowMirrorStatus{TargetInfoHash: descriptorHash(targetInfo)},
	}
}

// fanoutFixture reconciles a set of mirrors of one flow through a
// reconciler whose opener is the inline fake, and hands the test the
// pieces it asserts on.
type fanoutFixture struct {
	r      *SourceReconciler
	opener *fakeOpener
	c      client.Client
	scheme *runtime.Scheme
}

func newFanoutFixture(t *testing.T, mirrors ...*mxlv1alpha1.MxlFlowMirror) *fanoutFixture {
	t.Helper()
	scheme := newSourceTestScheme(t)
	objs := make([]client.Object, 0, len(mirrors))
	for _, m := range mirrors {
		objs = append(objs, m)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&mxlv1alpha1.MxlFlowMirror{}, &mxlv1alpha1.MxlFlow{}).
		WithObjects(withDescriptors(objs...)...).
		Build()

	opener := &fakeOpener{
		loopFn: func(ctx context.Context, _ string, _ *sourceEntry) { <-ctx.Done() },
	}
	r := &SourceReconciler{
		Client:        c,
		Scheme:        scheme,
		NodeName:      "node-a",
		opener:        opener,
		FlushInterval: time.Hour,
		sources:       map[types.NamespacedName]*sourceEntry{},
		shared:        map[sourceKey]*sharedSource{},
		attempts:      attemptTable[sourceAddInputs]{},
		rebuilds:      map[sourceKey]uint32{},
	}
	f := &fanoutFixture{r: r, opener: opener, c: c, scheme: scheme}
	t.Cleanup(f.closeAll)
	return f
}

// closeAll tears every live entry down, so the stand-in transfer
// goroutines do not outlive the test and trip goleak.
func (f *fanoutFixture) closeAll() {
	f.r.mu.Lock()
	keys := make([]types.NamespacedName, 0, len(f.r.sources))
	for k := range f.r.sources {
		keys = append(keys, k)
	}
	f.r.mu.Unlock()
	for _, k := range keys {
		f.r.closeEntry(k)
	}
	f.r.mu.Lock()
	f.r.shared = map[sourceKey]*sharedSource{}
	f.r.mu.Unlock()
}

func (f *fanoutFixture) reconcile(t *testing.T, name string) {
	t.Helper()
	key := types.NamespacedName{Namespace: "ns1", Name: name}
	_, err := f.r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	require.NoError(t, err)
}

func (f *fanoutFixture) delete(t *testing.T, name string) {
	t.Helper()
	key := types.NamespacedName{Namespace: "ns1", Name: name}
	var m mxlv1alpha1.MxlFlowMirror
	require.NoError(t, f.c.Get(context.Background(), key, &m))
	require.NoError(t, f.c.Delete(context.Background(), &m))
	_, err := f.r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	require.NoError(t, err)
}

func (f *fanoutFixture) sharedFor(flowID string, provider fabrics.Provider) *sharedSource {
	f.r.mu.Lock()
	defer f.r.mu.Unlock()
	return f.r.shared[sourceKey{flowID: flowID, provider: provider}]
}

func (f *fanoutFixture) entry(name string) *sourceEntry {
	f.r.mu.Lock()
	defer f.r.mu.Unlock()
	return f.r.sources[types.NamespacedName{Namespace: "ns1", Name: name}]
}

// Mirrors of one flow share one source, the flow's configuration read
// once. Each gets its own reader, initiator and loop: an initiator posts
// every transfer to all its targets and reports not-ready while any of
// them has work pending (afterProgressResult in RCInitiator.cpp and
// RDMInitiator.cpp).
func TestSource_MirrorsOfOneFlowShareOneSource(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m3", "flow-1", "node-d", "info-d", mxlv1alpha1.ProviderTCP),
	)
	for _, n := range []string{"m1", "m2", "m3"} {
		f.reconcile(t, n)
	}

	assert.Equal(t, int32(1), f.opener.opens.Load(), "three mirrors of one flow must read its configuration once")
	assert.Equal(t, int32(3), f.opener.attaches.Load(), "each mirror sets up its own initiator")
	assert.ElementsMatch(t, []string{"info-b", "info-c", "info-d"}, f.opener.addedTargets())

	s := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, s)
	assert.Len(t, s.mirrors, 3)
	links := map[*sourceLink]bool{}
	for _, n := range []string{"m1", "m2", "m3"} {
		e := f.entry(n)
		require.NotNil(t, e)
		require.NotNil(t, e.link)
		assert.True(t, linkRunning(e.link), n)
		links[e.link] = true
	}
	assert.Len(t, links, 3, "no two mirrors share a link")
}

func TestSource_MirrorsOfOneFlowOnDifferentProvidersDoNotShare(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderVerbs),
	)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")

	assert.Equal(t, int32(2), f.opener.opens.Load())
	require.NotNil(t, f.sharedFor("flow-1", fabrics.ProviderTCP))
	require.NotNil(t, f.sharedFor("flow-1", fabrics.ProviderVerbs))
}

// A transfer that never completes holds up its own mirror only. With
// one initiator for every mirror of a flow, MakeProgress reported the
// stalled target as not-ready for all of them.
func TestSource_AStalledMirrorDoesNotHoldAnotherOfTheSameFlow(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-stalled", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-healthy", mxlv1alpha1.ProviderTCP),
	)
	start := time.Now()
	// One flow: both loops probe the same head, a grain per ms.
	probe := func() (uint64, error) { return 1000 + uint64(time.Since(start)/time.Millisecond), nil }
	var stalledPosts atomic.Int32
	f.opener.loopFn = func(ctx context.Context, info string, e *sourceEntry) {
		done := make(chan struct{})
		transfer := func(uint64) (uint64, error) {
			if info == "info-stalled" {
				stalledPosts.Add(1)
			}
			return 1, nil
		}
		connected := false
		progress := func() error {
			if info == "info-stalled" && connected {
				time.Sleep(time.Millisecond)
				return fabrics.ErrNotReady
			}
			connected = true
			return nil
		}
		p, tr := readable(probe, transfer)
		runTransferLoop(ctx, done, "flow-1", p, tr, progress, progress, time.Millisecond, time.Millisecond, e)
	}
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")

	require.Eventually(t, func() bool { return f.entry("m2").progress.Load() >= 20 }, time.Second, time.Millisecond,
		"the healthy mirror keeps completing while the other one's transfer is outstanding")
	assert.Zero(t, f.entry("m1").progress.Load())
	assert.Equal(t, int32(1), stalledPosts.Load(), "the stalled mirror posts nothing while its transfer is outstanding")
}

func TestSource_DeletingOneMirrorLeavesTheOthersTransferring(t *testing.T) {
	// A teardown must not reach past the mirror being deleted and tear
	// down the source the other mirrors of the flow transfer through.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m3", "flow-1", "node-d", "info-d", mxlv1alpha1.ProviderTCP),
	)
	for _, n := range []string{"m1", "m2", "m3"} {
		f.reconcile(t, n)
	}
	s := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, s)
	m2Link := f.entry("m2").link

	f.delete(t, "m2")

	assert.Equal(t, []string{"info-c"}, f.opener.removedTargets())
	assert.Equal(t, int32(1), f.opener.opens.Load(), "a detach must not reopen anything")
	assert.Same(t, s, f.sharedFor("flow-1", fabrics.ProviderTCP))
	assert.False(t, linkRunning(m2Link))
	assert.Nil(t, f.entry("m2"))
	assert.True(t, linkRunning(f.entry("m1").link))
	assert.True(t, linkRunning(f.entry("m3").link))
	assert.Len(t, s.mirrors, 2)
}

func TestSource_LastMirrorLeavingClosesTheSharedSource(t *testing.T) {
	// A source no mirror transfers through is dropped, so the next
	// mirror reads the flow's configuration again.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")
	require.NotNil(t, f.sharedFor("flow-1", fabrics.ProviderTCP))

	f.delete(t, "m1")
	require.NotNil(t, f.sharedFor("flow-1", fabrics.ProviderTCP))

	f.delete(t, "m2")
	assert.Nil(t, f.sharedFor("flow-1", fabrics.ProviderTCP),
		"the last mirror to leave must release the shared source")
	assert.ElementsMatch(t, []string{"info-b", "info-c"}, f.opener.removedTargets())
}

func TestSource_TargetInfoRotationDoesNotDisturbTheOtherMirrors(t *testing.T) {
	// A target gateway restarting republishes its info on a fresh
	// address. Only that mirror's link is replaced.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")
	s := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, s)
	m1Entry := f.entry("m1")
	require.NotNil(t, m1Entry)

	ctx := context.Background()
	key := types.NamespacedName{Namespace: "ns1", Name: "m2"}
	var m mxlv1alpha1.MxlFlowMirror
	require.NoError(t, f.c.Get(ctx, key, &m))
	publishDescriptor(t, f.c, key, "info-c2")
	f.reconcile(t, "m2")

	assert.Equal(t, int32(1), f.opener.opens.Load(),
		"a rotated target info must not rebuild the source the other mirrors transfer through")
	assert.Equal(t, []string{"info-c"}, f.opener.removedTargets())
	assert.Equal(t, []string{"info-b", "info-c", "info-c2"}, f.opener.addedTargets())
	assert.Same(t, s, f.sharedFor("flow-1", fabrics.ProviderTCP))
	assert.Same(t, m1Entry, f.entry("m1"))
	assert.True(t, linkRunning(m1Entry.link))
	assert.Equal(t, "info-c2", f.entry("m2").infoStr)
}

func TestSource_ReaderRebuildReopensTheSourceForEveryAttachedMirror(t *testing.T) {
	// The stall watchdog tears down the whole source, so every mirror
	// on it loses its link and reader. Leaving them to a
	// watch would strand them: the events that would wake them --
	// origin lease renewals, MxlFlow status writes -- stop precisely
	// when the producer is in trouble.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")
	first := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, first)
	oldLinks := []*sourceLink{f.entry("m1").link, f.entry("m2").link}

	f.startWorker(t)
	f.r.rebuildWedgedReader(context.Background(),
		types.NamespacedName{Namespace: "ns1", Name: "m1"})

	require.Eventually(t, func() bool { return f.entry("m1") != nil && f.entry("m2") != nil },
		5*time.Second, time.Millisecond, "every mirror of the source is attached again")
	assert.Equal(t, int32(2), f.opener.opens.Load(),
		"the wedged source must be reopened exactly once for the whole flow")
	for _, l := range oldLinks {
		assert.False(t, linkRunning(l), "the loops on the wedged source must be stopped")
	}
	second := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, second)
	assert.NotSame(t, first, second)
	assert.Len(t, second.mirrors, 2, "both mirrors must be attached to the fresh source")
	assert.Equal(t, []string{"info-b", "info-c", "info-b", "info-c"}, f.opener.addedTargets())
}

func TestSource_ReaderRebuildBudgetIsSpentPerSharedSource(t *testing.T) {
	// The budget bounds reopens of a source, and one source carries
	// every mirror of the flow. Counting it per mirror would hand a
	// flow mirrored to N nodes N times the cap.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")

	skey := sourceKey{flowID: "flow-1", provider: fabrics.ProviderTCP}
	require.Equal(t, uint32(1), f.r.bumpReaderRebuilds(f.entry("m1").sourceKey()))
	require.Equal(t, uint32(2), f.r.bumpReaderRebuilds(f.entry("m2").sourceKey()),
		"a reopen asked for by either mirror spends the same source's budget")

	f.r.mu.Lock()
	got := f.r.rebuilds[skey]
	f.r.mu.Unlock()
	assert.Equal(t, uint32(2), got)
}

func TestSource_FailedAddTargetReleasesTheSourceItOpened(t *testing.T) {
	// A source whose first mirror could not attach is dropped; attach
	// closes the reader it opened for that mirror.
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
	)
	f.opener.attachFn = func(*sharedSource, string) error {
		return fmt.Errorf("%w: connect refused", errAddTargetFailed)
	}

	key := types.NamespacedName{Namespace: "ns1", Name: "m1"}
	res, err := f.r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)
	assert.Nil(t, f.sharedFor("flow-1", fabrics.ProviderTCP),
		"a source with no mirror must not be kept")
}

func TestSource_FailedAddTargetLeavesAnInUseSourceAlone(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	f.reconcile(t, "m1")
	s := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotNil(t, s)

	f.opener.attachFn = func(*sharedSource, string) error {
		return fmt.Errorf("%w: connect refused", errAddTargetFailed)
	}
	f.reconcile(t, "m2")

	assert.Same(t, s, f.sharedFor("flow-1", fabrics.ProviderTCP),
		"one mirror's AddTarget failure must not tear down the source another is using")
	assert.True(t, linkRunning(f.entry("m1").link))
	assert.Len(t, s.mirrors, 1)
}

// A grain the transfer loop passes over without offering it is a hole on
// the target, and is counted with why. A head more than maxMirrorLag
// ahead, as a producer catching up after a stall puts it, resyncs to
// the head; a grain the producer has already reused ages out and the
// loop jumps to the head.
func TestTransferLoop_CountsTheGrainsItPassesOver(t *testing.T) {
	f := newFanoutFixture(t, fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderVerbs))
	f.reconcile(t, "m1")
	e := f.entry("m1")
	require.NotNil(t, e)

	// 1000 is where the loop tunes in. 1030 is a catch-up burst: the
	// loop resyncs to it and drops 1003..1029. At 1034, within
	// maxMirrorLag, grain 1031 has aged out: the loop jumps to the head
	// and drops 1031..1034.
	h := &headScript{heads: []uint64{1000, 1001, 1002, 1030, 1034}}
	transfer := func(idx uint64) (uint64, error) {
		if idx == 1031 {
			return 0, errors.New(readerAgedOutMarker)
		}
		return 0, nil
	}
	_, stop := runGrainLoop(h.probe, transfer, func() error { return nil }, time.Second, e)
	require.Eventually(t, func() bool { return e.agedOutGrains.Load() > 0 }, time.Second, time.Millisecond)
	stop()

	col := &ThroughputCollector{NodeName: "n01", Source: f.r}
	require.NoError(t, testutil.CollectAndCompare(col, strings.NewReader(`
# HELP mxl_gateway_mirror_source_unsent_grains_total Grains the source half did not offer to the initiator, by reason: resync (the loop fell more than a few grains behind the head and resumed at it) or aged_out (the producer had reused the slot). Each one is a grain no target receives. An invalid grain is not counted here: its header is offered, and the target commits it invalid.
# TYPE mxl_gateway_mirror_source_unsent_grains_total counter
mxl_gateway_mirror_source_unsent_grains_total{domain="",flow_id="flow-1",node="n01",peer_node="node-b",provider="verbs",reason="aged_out"} 4
mxl_gateway_mirror_source_unsent_grains_total{domain="",flow_id="flow-1",node="n01",peer_node="node-b",provider="verbs",reason="resync"} 27
`), "mxl_gateway_mirror_source_unsent_grains_total"))
}

// Each mirror's sample batch is bounded by the sync hint its own target
// published with targetInfo: one target holds entries of 240 samples,
// another publishes none and holds libmxl's 10 ms default.
func TestSource_SampleBatchFollowsEachTargetsPublishedHint(t *testing.T) {
	small := fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP)
	small.Status.TargetMaxSyncBatchSizeHint = 240
	f := newFanoutFixture(t, small, fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP))
	rate := mxl.Rational{Num: 48000, Den: 1}
	f.opener.openFn = func(string, fabrics.Provider) (*sharedSource, error) {
		return &sharedSource{
			continuous: true,
			cfg:        mxl.FlowConfig{Common: mxl.CommonFlowConfig{Format: mxl.FormatAudio, GrainRate: rate, MaxSyncBatchSizeHint: 960}},
			interval:   grainInterval(rate),
		}, nil
	}
	var mu sync.Mutex
	batches := map[string]uint64{}
	f.opener.loopFn = func(ctx context.Context, info string, e *sourceEntry) {
		batch, _, _ := e.shared.sampleTiming(e.targetSyncHint)
		mu.Lock()
		batches[info] = batch
		mu.Unlock()
		<-ctx.Done()
	}

	f.reconcile(t, "m1")
	f.reconcile(t, "m2")

	require.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(batches) == 2 }, time.Second, 10*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, map[string]uint64{"info-b": 240, "info-c": 480}, batches)
}

// An initiator binds its interface once, at setup. A mirror the
// operator placed, or placed again, on another interface than the one
// its initiator is bound to moves to a fresh initiator bound to it; the
// other mirrors of the flow keep theirs.
func TestSource_PlacementMoveRebindsOnlyThatMirror(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-c", mxlv1alpha1.ProviderTCP),
	)
	t.Cleanup(f.closeAll)
	f.reconcile(t, "m1")
	f.reconcile(t, "m2")
	require.Equal(t, int32(2), f.opener.attaches.Load())
	other := f.entry("m2").link

	setPlacement := func(src string) {
		var m mxlv1alpha1.MxlFlowMirror
		require.NoError(t, f.c.Get(context.Background(), types.NamespacedName{Namespace: "ns1", Name: "m1"}, &m))
		m.Spec.Placement = &mxlv1alpha1.MxlFlowMirrorPlacement{SourceInterface: src, TargetInterface: "192.0.2.2"}
		require.NoError(t, f.c.Update(context.Background(), &m))
	}

	setPlacement("192.0.2.129")
	f.reconcile(t, "m1")
	assert.Equal(t, int32(3), f.opener.attaches.Load(), "the placed mirror is set up again")
	assert.Equal(t, "192.0.2.129", f.entry("m1").boundInterface)
	assert.Equal(t, int32(1), f.opener.opens.Load(), "the flow's source is not reopened")
	assert.Same(t, other, f.entry("m2").link, "the other mirror of the flow keeps its initiator")

	f.reconcile(t, "m1")
	assert.Equal(t, int32(3), f.opener.attaches.Load(), "a placement the initiator is bound to changes nothing")

	setPlacement("::ffff:192.0.2.129")
	f.reconcile(t, "m1")
	assert.Equal(t, int32(3), f.opener.attaches.Load(), "another spelling of the bound address is the same interface")
}

// rotate publishes the flow's Origin on node-a as appeared at.
func (f *fanoutFixture) rotate(t *testing.T, flowID string, at time.Time) {
	t.Helper()
	ctx := context.Background()
	var flow mxlv1alpha1.MxlFlow
	require.NoError(t, f.c.Get(ctx, types.NamespacedName{Name: flowID}, &flow))
	flow.Status.Locations = []mxlv1alpha1.MxlFlowLocation{{
		NodeName: "node-a", Phase: mxlv1alpha1.MxlFlowLocationOrigin, AppearedAt: ptr.To(metav1.NewTime(at)),
	}}
	require.NoError(t, f.c.Status().Update(ctx, &flow))
}

// newRotationFixture has n mirrors, m0 and up, of flow-1 attached.
func newRotationFixture(t *testing.T, n int) (*fanoutFixture, []string) {
	t.Helper()
	var mirrors []*mxlv1alpha1.MxlFlowMirror
	var names []string
	for i := range n {
		names = append(names, fmt.Sprintf("m%d", i))
		mirrors = append(mirrors, fanoutMirror(names[i], "flow-1", fmt.Sprintf("node-%d", i), fmt.Sprintf("info-%d", i), mxlv1alpha1.ProviderTCP))
	}
	f := newFanoutFixture(t, mirrors...)
	flow := &mxlv1alpha1.MxlFlow{ObjectMeta: metav1.ObjectMeta{Name: "flow-1"}, Spec: mxlv1alpha1.MxlFlowSpec{ID: "flow-1"}}
	require.NoError(t, f.c.Create(context.Background(), flow))
	for _, name := range names {
		f.reconcile(t, name)
	}
	return f, names
}

// Attaching a mirror takes 60 to 250 ms on RDMA hardware. The mirrors of
// a flow whose producer came back are queued, so that the controller's
// workers attach them side by side: one after another, in the reconcile
// that saw the rotation, the last one missed the sum.
func TestSource_AnOriginRotationQueuesTheOtherMirrors(t *testing.T) {
	f, _ := newRotationFixture(t, 3)
	f.r.redialEvents = make(chan event.GenericEvent, 8)
	f.rotate(t, "flow-1", time.Now().Add(time.Hour))

	f.reconcile(t, "m1")

	assert.NotNil(t, f.entry("m1"))
	assert.Equal(t, int32(4), f.opener.attaches.Load(), "only the reconciled mirror is attached inline")
	assert.Equal(t, int32(3), f.opener.detaches.Load(), "every mirror leaves the old ring")
	var queued []string
	for len(f.r.redialEvents) > 0 {
		queued = append(queued, (<-f.r.redialEvents).Object.GetName())
	}
	assert.ElementsMatch(t, []string{"m0", "m2"}, queued)
}

// Two mirrors of a flow see one rotation. The second one tears nothing
// down: by then the flow's source is the one the first opened.
func TestSource_ARotationIsActedOnOnce(t *testing.T) {
	f, _ := newRotationFixture(t, 1)
	old := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.Len(t, f.r.closeSharedSource(old), 1)
	f.reconcile(t, "m0")
	fresh := f.sharedFor("flow-1", fabrics.ProviderTCP)
	require.NotSame(t, old, fresh)

	assert.Empty(t, f.r.closeSharedSource(old))
	assert.Same(t, fresh, f.sharedFor("flow-1", fabrics.ProviderTCP))
	assert.True(t, linkRunning(f.entry("m0").link))
}

// A source torn down while a mirror is being attached to it does not know
// that mirror yet. Kept, it would tail the old ring for good.
func TestSource_AMirrorAttachedToATornDownSourceIsAttachedAgain(t *testing.T) {
	f := newFanoutFixture(t, fanoutMirror("m1", "flow-1", "node-b", "info-b", mxlv1alpha1.ProviderTCP))
	f.opener.attachFn = func(s *sharedSource, _ string) error {
		f.r.closeSharedSource(s)
		return nil
	}
	key := types.NamespacedName{Namespace: "ns1", Name: "m1"}
	res, err := f.r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.True(t, res.Requeue)
	assert.Nil(t, f.entry("m1"))
	assert.Equal(t, []string{"info-b"}, f.opener.removedTargets())

	f.opener.attachFn = nil
	f.reconcile(t, "m1")
	assert.Same(t, f.sharedFor("flow-1", fabrics.ProviderTCP), f.entry("m1").shared)
}

// One target that cannot be added does not take the source from under a
// mirror that is still being attached to it, which would start over.
func TestSource_AFailedAttachLeavesTheOthersTheirSource(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("bad", "flow-1", "node-b", "info-bad", mxlv1alpha1.ProviderTCP),
		fanoutMirror("good", "flow-1", "node-c", "info-good", mxlv1alpha1.ProviderTCP))
	f.opener.attachFn = func(_ *sharedSource, info string) error {
		if info == "info-bad" {
			return fmt.Errorf("%w: connect refused", errAddTargetFailed)
		}
		f.reconcile(t, "bad")
		return nil
	}
	f.reconcile(t, "good")
	require.NotNil(t, f.entry("good"))
	assert.Same(t, f.sharedFor("flow-1", fabrics.ProviderTCP), f.entry("good").shared)
}

// The flow's source is dropped while a mirror that needs one of its own
// is opening it. Installed, that one would keep a reader open that all
// other mirrors of the flow wait for.
func TestSource_NoSourceIsOpenedIntoADrain(t *testing.T) {
	f := newFanoutFixture(t,
		fanoutMirror("m1", "flow-1", "node-b", "info-1", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m2", "flow-1", "node-c", "info-2", mxlv1alpha1.ProviderVerbs))
	f.reconcile(t, "m1")
	f.opener.openFn = func(_ string, p fabrics.Provider) (*sharedSource, error) {
		if p == fabrics.ProviderVerbs {
			f.r.closeSharedSource(f.sharedFor("flow-1", fabrics.ProviderTCP))
		}
		return &sharedSource{}, nil
	}
	res, err := f.r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns1", Name: "m2"}})
	require.NoError(t, err)
	assert.True(t, res.Requeue)
	assert.Empty(t, f.r.readers, "the flow has drained")

	f.opener.openFn = nil
	for _, name := range []string{"m1", "m2"} {
		f.reconcile(t, name)
		assert.NotNil(t, f.entry(name))
	}
}

// startWorkers stands in for the controller: n workers on its workqueue,
// which gives a key to one of them at a time.
func (f *fanoutFixture) startWorkers(t *testing.T, n int) workqueue.TypedRateLimitingInterface[types.NamespacedName] {
	t.Helper()
	f.r.redialEvents = make(chan event.GenericEvent, 64)
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[types.NamespacedName]())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-f.r.redialEvents:
				queue.Add(client.ObjectKeyFromObject(ev.Object))
			}
		}
	})
	for range n {
		wg.Go(func() {
			for {
				key, quit := queue.Get()
				if quit {
					return
				}
				res, err := f.r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
				if err != nil && ctx.Err() == nil {
					t.Errorf("reconcile %s: %v", key, err)
				}
				queue.Done(key)
				if res.Requeue {
					queue.Add(key)
				}
			}
		})
	}
	t.Cleanup(func() {
		cancel()
		queue.ShutDown()
		wg.Wait()
	})
	return queue
}

// Rotations while several workers reconcile the mirrors of one flow, each
// mirror on one worker at a time as the workqueue has it. Every mirror
// ends on the flow's current source, and none ever has two links.
func TestSource_RotationsWithSeveralWorkers(t *testing.T) {
	f, names := newRotationFixture(t, 6)
	// The mirrors attached by the fixture run its first loopFn.
	for _, name := range names {
		f.r.closeEntry(types.NamespacedName{Namespace: "ns1", Name: name})
	}
	var mu sync.Mutex
	live := map[string]int{}
	f.opener.loopFn = func(ctx context.Context, info string, _ *sourceEntry) {
		mu.Lock()
		live[info]++
		if live[info] > 1 {
			t.Errorf("%s has %d links", info, live[info])
		}
		mu.Unlock()
		<-ctx.Done()
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		live[info]--
		mu.Unlock()
	}
	queue := f.startWorkers(t, sourceConcurrentReconciles)
	settled := func() bool {
		var flow mxlv1alpha1.MxlFlow
		if err := f.c.Get(context.Background(), types.NamespacedName{Name: "flow-1"}, &flow); err != nil {
			return false
		}
		s := f.sharedFor("flow-1", fabrics.ProviderTCP)
		if s == nil || !s.lastObservedOriginAt.Load().Equal(flow.Status.Locations[0].AppearedAt.Time) {
			return false
		}
		for _, name := range names {
			if e := f.entry(name); e == nil || e.shared != s || !linkRunning(e.link) {
				return false
			}
		}
		return true
	}
	for i := range 100 {
		f.rotate(t, "flow-1", time.Now().Add(time.Duration(i+1)*time.Hour).Truncate(time.Second))
		// As the watch on the MxlFlow does.
		for _, name := range names {
			queue.Add(types.NamespacedName{Namespace: "ns1", Name: name})
		}
		if i%3 == 0 {
			require.Eventually(t, settled, 5*time.Second, time.Millisecond, "rotation %d", i)
		}
	}
	require.Eventually(t, settled, 5*time.Second, time.Millisecond)
}

// readerOpener opens real libmxl readers and no fabric side.
type readerOpener struct{ inst *mxl.Instance }

func (o readerOpener) open(k sourceKey) (*sharedSource, error) {
	r, err := o.inst.NewReader(k.flowID)
	if err != nil {
		return nil, err
	}
	return &sharedSource{}, r.Close()
}

func (o readerOpener) attach(s *sharedSource, _ string, _ *sourceEntry) (*sourceLink, error) {
	r, err := o.inst.NewReader(s.key.flowID)
	if err != nil {
		return nil, err
	}
	time.Sleep(5 * time.Millisecond)
	return &sourceLink{reader: r}, nil
}

func (o readerOpener) detach(l *sourceLink) {
	time.Sleep(time.Duration(rand.IntN(10)) * time.Millisecond)
	_ = l.reader.Close()
}

// libmxl gives everyone who opens a flow the reader it has, until the last
// of them closes it. One mirror opened again while another still holds the
// replaced ring would be on that ring, and so would every one after it, for
// good: the source then carries the new Origin. The mirrors on another
// provider read through the same reader.
func TestSource_EveryMirrorLeavesAReplacedRing(t *testing.T) {
	dir := t.TempDir()
	instance := func() *mxl.Instance {
		inst, err := mxl.NewInstance(dir, "")
		require.NoError(t, err)
		t.Cleanup(func() { _ = inst.Close() })
		return inst
	}
	producer, gateway := instance(), instance()
	ring := func(head uint64) *mxl.Writer {
		w, created, err := producer.NewWriter(sharedFlowAudioDef)
		require.NoError(t, err)
		require.True(t, created)
		writeRun(t, w, head, 480, 1)
		return w
	}

	var mirrors []*mxlv1alpha1.MxlFlowMirror
	var names []string
	for i := range 6 {
		provider := mxlv1alpha1.ProviderTCP
		if i%3 == 2 {
			provider = mxlv1alpha1.ProviderVerbs
		}
		names = append(names, fmt.Sprintf("m%d", i))
		mirrors = append(mirrors, fanoutMirror(names[i], sharedFlowAudioID, fmt.Sprintf("node-%d", i), fmt.Sprintf("info-%d", i), provider))
	}
	f := newFanoutFixture(t, mirrors...)
	f.r.opener = readerOpener{gateway}
	flow := &mxlv1alpha1.MxlFlow{ObjectMeta: metav1.ObjectMeta{Name: sharedFlowAudioID}, Spec: mxlv1alpha1.MxlFlowSpec{ID: sharedFlowAudioID}}
	require.NoError(t, f.c.Create(context.Background(), flow))
	w := ring(1000)
	for _, name := range names {
		f.reconcile(t, name)
	}

	queue := f.startWorkers(t, sourceConcurrentReconciles)
	enqueue := func() {
		for _, name := range names {
			queue.Add(types.NamespacedName{Namespace: "ns1", Name: name})
		}
	}
	onRing := func(head uint64) func() bool {
		return func() bool {
			f.r.mu.Lock()
			defer f.r.mu.Unlock()
			for _, name := range names {
				e := f.r.sources[types.NamespacedName{Namespace: "ns1", Name: name}]
				if e == nil {
					return false
				}
				if rt, err := e.link.reader.Runtime(); err != nil || rt.HeadIndex != head {
					return false
				}
			}
			return true
		}
	}
	for i := range 20 {
		require.NoError(t, w.Close())
		head := uint64(i+2) * 100000
		w = ring(head)
		if i%4 == 3 {
			// The stall watchdog's way, while watches wake the mirrors.
			go f.r.rebuildWedgedReader(context.Background(), types.NamespacedName{Namespace: "ns1", Name: "m0"})
		} else {
			f.rotate(t, sharedFlowAudioID, time.Now().Add(time.Duration(i+1)*time.Hour))
		}
		enqueue()
		require.Eventually(t, onRing(head), 5*time.Second, time.Millisecond, "ring %d", i)
	}
	require.NoError(t, w.Close())
}

// Producer restarts while the mirrors of one flow, on two providers, take
// their time to open and one attach in five fails: no mirror is left
// waiting for a flow that does not drain.
func TestSource_RotationsWithFailingAttaches(t *testing.T) {
	f, names := newRotationFixture(t, 6)
	for i, name := range names {
		if i%3 != 2 {
			continue
		}
		var m mxlv1alpha1.MxlFlowMirror
		require.NoError(t, f.c.Get(context.Background(), types.NamespacedName{Namespace: "ns1", Name: name}, &m))
		m.Spec.Provider = mxlv1alpha1.ProviderVerbs
		require.NoError(t, f.c.Update(context.Background(), &m))
	}
	pause := func() { time.Sleep(time.Duration(rand.IntN(3000)) * time.Microsecond) }
	f.opener.openFn = func(string, fabrics.Provider) (*sharedSource, error) {
		pause()
		return &sharedSource{}, nil
	}
	// No backoff outlasts a call: nothing publishes the attempt count
	// back to zero here, so it would double with every failure.
	var calls atomic.Int64
	f.r.nowFn = func() time.Time { return time.Now().Add(time.Duration(calls.Add(1)) * time.Minute) }
	var calm atomic.Bool
	f.opener.attachFn = func(*sharedSource, string) error {
		pause()
		if !calm.Load() && rand.IntN(5) == 0 {
			return fmt.Errorf("%w: connect refused", errAddTargetFailed)
		}
		return nil
	}
	queue := f.startWorkers(t, sourceConcurrentReconciles)
	enqueue := func() {
		for _, name := range names {
			queue.Add(types.NamespacedName{Namespace: "ns1", Name: name})
		}
	}
	for i := range 40 {
		calm.Store(false)
		f.rotate(t, "flow-1", time.Now().Add(time.Duration(i+1)*time.Hour))
		enqueue()
		time.Sleep(5 * time.Millisecond)
		calm.Store(true)
		require.Eventually(t, func() bool {
			// The workers do not act on RequeueAfter.
			enqueue()
			for _, name := range names {
				if e := f.entry(name); e == nil || f.sharedFor("flow-1", e.provider()) != e.shared {
					return false
				}
			}
			return true
		}, 10*time.Second, 5*time.Millisecond, "rotation %d", i)
	}
}
