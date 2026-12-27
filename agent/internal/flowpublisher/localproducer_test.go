package flowpublisher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/qvest-digital/mxl-k8s/agent/internal/flowlock"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// A producer that restarts onto a node a mirror targets opens the
// mirror's copy and takes it over. The mirror still names this node,
// so the inference alone keeps the node Ready, the previous Origin goes
// Stale, and the flow is left with no Origin anywhere: no consumer on
// any node can resolve it, and the operator collects it. A producer
// among the writers is the evidence that the node is the Origin now.

func mirrorOnN1() *mxlv1alpha1.MxlFlowMirror {
	return &mxlv1alpha1.MxlFlowMirror{
		ObjectMeta: metaNS("ns", "m1"),
		Spec:       mxlv1alpha1.MxlFlowMirrorSpec{FlowID: validFlowID, SourceNode: "n2", TargetNode: "n1"},
	}
}

// holdWriter takes, from this process, the shared lock a libmxl writer
// holds on the flow's data file, so the real lock table lists it.
func holdWriter(t *testing.T, domain string) {
	t.Helper()
	f, err := os.Create(filepath.Join(domain, validFlowID+".mxl-flow", "data"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	require.NoError(t, syscall.Flock(int(f.Fd()), syscall.LOCK_SH))
}

// thisProcess stands in for a producer's pid: the writer holdWriter
// takes is this process's.
func thisProcess(_ context.Context, pid int32) bool { return pid == int32(os.Getpid()) }

// noProducer finds every writer to be mxl-k8s's own.
func noProducer(context.Context, int32) bool { return false }

func TestPublishAppeared_ProducerInAMirrorTarget_ClaimsOrigin(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		WithObjects(mirrorOnN1(), existingFlow()).
		Build()
	lease := &fakeLease{}
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1", Lease: lease,
	}

	require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))

	assert.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, c, "n1"))
	assert.Equal(t, []string{validFlowID}, lease.renewed)
}

// On mxlfs the gateway replaces a placeholder of a geometry the flow no
// longer has: the old placeholder's marker goes while the new one's
// writer, the gateway's, is attached. A directory read in that window
// has a writer, no mirror and the old definition. Taken for the
// producer's, it claimed Origin on a node nothing produces on and wrote
// the old geometry over the one the producer had just published.
func TestPublishAppeared_OnlyMxlK8sWrites_ClaimsNothing(t *testing.T) {
	domain := t.TempDir()
	dir := filepath.Join(domain, validFlowID+".mxl-flow")
	require.NoError(t, os.Mkdir(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, FlowDefName),
		[]byte(`{"id":"`+validFlowID+`","frame_width":1280}`), 0o644))
	holdWriter(t, domain)
	produced := []byte(`{"id":"` + validFlowID + `","frame_width":1920}`)
	flow := &mxlv1alpha1.MxlFlow{
		ObjectMeta: ObjectMeta(validFlowID),
		Spec:       mxlv1alpha1.MxlFlowSpec{ID: validFlowID, Definition: runtime.RawExtension{Raw: produced}},
		Status: mxlv1alpha1.MxlFlowStatus{Locations: []mxlv1alpha1.MxlFlowLocation{
			{NodeName: "n2", Phase: mxlv1alpha1.MxlFlowLocationOrigin},
		}},
	}
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		WithObjects(flow).
		Build()
	lease := &fakeLease{}
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: noProducer, Ours: thisProcess,
		DomainPath: domain, NodeName: "n1", Lease: lease,
	}

	require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))

	var got mxlv1alpha1.MxlFlow
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(flow), &got))
	assert.JSONEq(t, string(produced), string(got.Spec.Definition.Raw),
		"only the producer's directory describes the flow")
	assert.Empty(t, localPhase(t, &got, "n1"))
	assert.Empty(t, lease.renewed)
}

// A writer neither a producer nor mxl-k8s's own, as one whose pod does
// not resolve yet, is no evidence against the Origin it always had.
func TestPublishAppeared_UnresolvedWriter_ClaimsOrigin(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		Build()
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: noProducer, Ours: noProducer,
		DomainPath: domain, NodeName: "n1",
	}

	require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))

	assert.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, c, "n1"))
}

// A placeholder a mirror had already filled has no marker left to
// remove, so the takeover publishes nothing: the promote pass is what
// has to find it.
func TestRescan_ProducerTookOverAMirrorCopy_PromotesToOrigin(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := readyFlowOnN1(t)
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1",
	}

	require.NoError(t, p.promoteStaleLocalOrigins(context.Background(), map[string]struct{}{validFlowID: {}}))

	assert.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, c, "n1"))
}

// Until the takeover is published the flow can have no Origin at all:
// the old node drops its copy at once, and every mirror stays pointed at
// it. Waiting for the rescan left that so for up to 30 seconds.
func TestTakeoverWatch_ProducerTookOverAMirrorCopy_PromotesToOrigin(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := readyFlowOnN1(t)
	lease := &fakeLease{}
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1", Lease: lease,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); p.RunTakeoverWatch(ctx, time.Millisecond) }()
	t.Cleanup(func() { cancel(); <-done })

	require.Eventually(t, func() bool {
		return phaseOnNode(t, c, "n1") == mxlv1alpha1.MxlFlowLocationOrigin
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
	assert.Equal(t, []string{validFlowID}, lease.renewed, "a takeover is published once")
}

// A producer is looked at from the second pass that finds it until its
// node reads Origin, and again only after it has gone and another came.
func TestTakeoverWatch_LooksAtAProducerUntilItsNodeIsOrigin(t *testing.T) {
	ctx := context.Background()
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	producing := false
	p := &Publisher{
		Client: readyFlowOnN1(t), WriterAttached: writerAttached,
		Producer:   func(context.Context, int32) bool { return producing },
		DomainPath: domain, NodeName: "n1",
	}

	checked := p.promoteTakeovers(ctx, map[string]bool{})
	assert.Empty(t, checked, "the gateway filling the copy is no producer")

	producing = true
	checked = p.promoteTakeovers(ctx, checked)
	assert.Equal(t, map[string]bool{validFlowID: false}, checked)
	assert.Equal(t, mxlv1alpha1.MxlFlowLocationReady, phaseOnNode(t, p.Client, "n1"))
	checked = p.promoteTakeovers(ctx, checked)
	assert.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, p.Client, "n1"))
	checked = p.promoteTakeovers(ctx, checked)
	assert.Equal(t, map[string]bool{validFlowID: true}, checked)

	p.Client = nil // any API call from here on panics
	checked = p.promoteTakeovers(ctx, checked)
	assert.Equal(t, map[string]bool{validFlowID: true}, checked)

	producing = false
	assert.Empty(t, p.promoteTakeovers(ctx, checked))
}

// One API error must not leave the takeover to the 30 second rescan.
func TestTakeoverWatch_RetriesAfterAnAPIError(t *testing.T) {
	ctx := context.Background()
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	fail := true
	c := interceptor.NewClient(readyFlowOnN1(t).(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if fail {
				return errors.New("API server unreachable")
			}
			return w.Get(ctx, key, obj, opts...)
		},
	})
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1",
	}

	checked := p.promoteTakeovers(ctx, p.promoteTakeovers(ctx, map[string]bool{}))
	assert.Equal(t, map[string]bool{validFlowID: false}, checked)

	fail = false
	p.promoteTakeovers(ctx, checked)
	assert.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, c, "n1"))
}

// A flow with no location here is a new one its event is publishing.
func TestTakeoverWatch_LeavesANewFlowToItsEvent(t *testing.T) {
	ctx := context.Background()
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		WithObjects(existingFlow()).
		Build()
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1",
	}

	p.promoteTakeovers(ctx, p.promoteTakeovers(ctx, map[string]bool{}))

	assert.Empty(t, phaseOnNode(t, c, "n1"))
}

// A rescan lists the writers before it goes through the flows. A
// producer that came in between must not be demoted by that old list.
func TestRescan_WriterCameAfterTheListing_IsNotDemoted(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	c := readyFlowOnN1(t)
	p := &Publisher{
		Client: c, WriterAttached: writerAttached,
		DomainPath: domain, NodeName: "n1",
	}

	require.NoError(t, p.retireUnheldLocations(context.Background(),
		map[string]struct{}{validFlowID: {}}, map[string]struct{}{}))

	assert.Equal(t, mxlv1alpha1.MxlFlowLocationReady, phaseOnNode(t, c, "n1"))
}

// Without a producer, or without the probe as off mxlfs, a mirror copy
// stays Ready and a healthy location is left alone.
func TestRescan_MirrorCopyWithoutProducer_StaysReady(t *testing.T) {
	for name, producer := range map[string]func(context.Context, int32) bool{
		"no probe":    nil,
		"no producer": noProducer,
	} {
		t.Run(name, func(t *testing.T) {
			domain := t.TempDir()
			writeFlowDir(t, domain, validFlowID)
			holdWriter(t, domain)
			c := readyFlowOnN1(t)
			p := &Publisher{
				Client: c, WriterAttached: writerAttached, Producer: producer,
				DomainPath: domain, NodeName: "n1",
			}
			require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))
			require.NoError(t, p.promoteStaleLocalOrigins(context.Background(), map[string]struct{}{validFlowID: {}}))
			assert.Equal(t, mxlv1alpha1.MxlFlowLocationReady, phaseOnNode(t, c, "n1"))
		})
	}
}

// The rescan asks about a producer only where the node is not Origin
// yet. An Origin re-published every pass restamps AppearedAt, which the
// source gateway reads as the writer rotating, and reopens its reader
// once a pass.
func TestRescan_ProducerOnAnOrigin_LeavesItAlone(t *testing.T) {
	domain := t.TempDir()
	writeFlowDir(t, domain, validFlowID)
	holdWriter(t, domain)
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		WithObjects(existingFlow()).
		Build()
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: thisProcess,
		DomainPath: domain, NodeName: "n1",
	}
	require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))
	require.Equal(t, mxlv1alpha1.MxlFlowLocationOrigin, phaseOnNode(t, c, "n1"))
	var before mxlv1alpha1.MxlFlow
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Name: validFlowID}, &before))

	require.NoError(t, p.promoteStaleLocalOrigins(context.Background(), map[string]struct{}{validFlowID: {}}))

	var after mxlv1alpha1.MxlFlow
	require.NoError(t, c.Get(context.Background(), client.ObjectKey{Name: validFlowID}, &after))
	assert.Equal(t, before.ResourceVersion, after.ResourceVersion,
		"a healthy Origin must not be re-published")
}

// The rescan reads the node's lock table once a pass however many
// copies it asks about: read per copy, every pass would read every lock
// on the node once per flow.
func TestRescan_ReadsTheLockTableOncePerPass(t *testing.T) {
	ctx := context.Background()
	domain := t.TempDir()
	b := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{})
	onDisk := map[string]struct{}{}
	for i, id := range []string{validFlowID, "11111111-2222-3333-4444-666666666666"} {
		writeFlowDir(t, domain, id)
		b = b.WithObjects(
			&mxlv1alpha1.MxlFlow{ObjectMeta: ObjectMeta(id), Spec: mxlv1alpha1.MxlFlowSpec{ID: id}},
			&mxlv1alpha1.MxlFlowMirror{
				ObjectMeta: metaNS("ns", fmt.Sprintf("m%d", i)),
				Spec:       mxlv1alpha1.MxlFlowMirrorSpec{FlowID: id, SourceNode: "n2", TargetNode: "n1"},
			})
		onDisk[id] = struct{}{}
	}
	c := b.Build()
	reads := 0
	p := &Publisher{
		Client: c, WriterAttached: writerAttached, Producer: noProducer,
		DomainPath: domain, NodeName: "n1",
		ReadLocks: func() (flowlock.Locks, error) { reads++; return flowlock.Locks{}, nil },
	}
	for id := range onDisk {
		require.NoError(t, p.PublishAppeared(ctx, id+".mxl-flow"))
	}
	require.Equal(t, mxlv1alpha1.MxlFlowLocationReady, phaseOnNode(t, c, "n1"))

	reads = 0
	require.NoError(t, p.promoteStaleLocalOrigins(ctx, onDisk))

	assert.Equal(t, 1, reads)
}

// readyFlowOnN1 is a flow whose copy on n1 a mirror fills, published
// Ready.
func readyFlowOnN1(t *testing.T) client.Client {
	t.Helper()
	c := fake.NewClientBuilder().
		WithScheme(newScheme(t)).
		WithStatusSubresource(&mxlv1alpha1.MxlFlow{}).
		WithObjects(mirrorOnN1(), existingFlow()).
		Build()
	p := &Publisher{Client: c, WriterAttached: writerAttached, NodeName: "n1", DomainPath: t.TempDir()}
	writeFlowDir(t, p.DomainPath, validFlowID)
	require.NoError(t, p.PublishAppeared(context.Background(), validFlowID+".mxl-flow"))
	require.Equal(t, mxlv1alpha1.MxlFlowLocationReady, phaseOnNode(t, c, "n1"))
	return c
}
