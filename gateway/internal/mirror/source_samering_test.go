package mirror

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/qvest-digital/go-mxl/mxl"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
	"github.com/qvest-digital/mxl-k8s/gateway/internal/instance"
)

const (
	videoID = listingFlowID
	audioID = "8c3e0b5f-6a1d-4f2e-b7c9-1d4a2e6f8b03" // sharedFlowAudioDef's
)

// ringOpener opens sources and readers as production does and has no
// fabric side.
type ringOpener struct {
	*fakeOpener
	real *libmxlOpener
	h    *instance.Handles

	mu      sync.Mutex
	readers map[*sourceLink]*mxl.Reader
}

func (o *ringOpener) open(k sourceKey) (*sharedSource, error) {
	o.opens.Add(1)
	return o.real.open(k)
}

func (o *ringOpener) attach(s *sharedSource, info string, e *sourceEntry) (*sourceLink, error) {
	r, err := newReader(o.h.MXL(), s.key.flowID)
	if err != nil {
		return nil, err
	}
	l, err := o.fakeOpener.attach(s, info, e)
	o.mu.Lock()
	defer o.mu.Unlock()
	o.readers[l] = r
	return l, err
}

func (o *ringOpener) detach(l *sourceLink) {
	o.fakeOpener.detach(l)
	o.mu.Lock()
	defer o.mu.Unlock()
	_ = o.readers[l].Close()
	delete(o.readers, l)
}

type ringFixture struct {
	*fanoutFixture
	opener *ringOpener
	flowID string
	def    string
}

// newRingFixture has the mirrors m0 on TCP and m1 on second of a flow
// whose origin appeared at appeared, if any.
func newRingFixture(t *testing.T, flowID, def string, second mxlv1alpha1.MxlFabricsProvider, appeared time.Time) *ringFixture {
	t.Helper()
	// On disk: two video rings do not fit a container's default /dev/shm.
	h, err := instance.Open(t.TempDir(), false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close() })
	f := newFanoutFixture(t,
		fanoutMirror("m0", flowID, "node-0", "info-0", mxlv1alpha1.ProviderTCP),
		fanoutMirror("m1", flowID, "node-1", "info-1", second))
	f.r.Domains = &instance.Set{Primary: h}
	f.r.redialEvents = make(chan event.GenericEvent, 8)
	o := &ringOpener{fakeOpener: f.opener, real: &libmxlOpener{Domains: f.r.Domains}, h: h, readers: map[*sourceLink]*mxl.Reader{}}
	f.r.opener = o
	require.NoError(t, f.c.Create(t.Context(), &mxlv1alpha1.MxlFlow{
		ObjectMeta: metav1.ObjectMeta{Name: flowID}, Spec: mxlv1alpha1.MxlFlowSpec{ID: flowID}}))
	if !appeared.IsZero() {
		f.rotate(t, flowID, appeared)
	}
	return &ringFixture{fanoutFixture: f, opener: o, flowID: flowID, def: def}
}

// ring creates the flow's ring as a producer does.
func (f *ringFixture) ring(t *testing.T) *mxl.Writer {
	t.Helper()
	w, created, err := f.opener.h.MXL().NewWriter(f.def)
	require.NoError(t, err)
	require.True(t, created)
	return w
}

// onRing asserts that mirror name reads the ring w writes.
func (f *ringFixture) onRing(t *testing.T, name string, w *mxl.Writer, index uint64) {
	t.Helper()
	g, err := w.OpenGrain(index)
	require.NoError(t, err)
	require.NoError(t, g.Commit(64, 0))
	e := f.entry(name)
	require.NotNil(t, e)
	rt, err := f.opener.readers[e.link].Runtime()
	require.NoError(t, err)
	assert.Equal(t, index, rt.HeadIndex, "%s is on a replaced ring", name)
}

// A restarted producer's ring is there before the agent has published its
// origin, and attaching the mirrors of a flow can take most of a second.
// Mirrors attached in between are on the new ring; attaching them all
// again when the origin arrives doubles the outage.
func TestSource_AnOriginOfTheRingBeingReadReopensNothing(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	flows := map[string][2]string{"video": {videoID, sharedFlowVideoDef}, "audio": {audioID, sharedFlowAudioDef}}
	for name, flow := range flows {
		for opened, before := range map[string]time.Time{"without an origin": {}, "with the old origin": now.Add(-time.Minute)} {
			t.Run(name+" opened "+opened, func(t *testing.T) {
				f := newRingFixture(t, flow[0], flow[1], mxlv1alpha1.ProviderTCP, before)
				w := f.ring(t)
				f.reconcile(t, "m0")
				f.reconcile(t, "m1")
				f.rotate(t, f.flowID, now.Add(time.Second))
				f.reconcile(t, "m0")
				f.reconcile(t, "m1")
				assert.Equal(t, int32(1), f.opener.opens.Load(), "the source was opened again on the ring it reads")
				assert.Zero(t, f.opener.detaches.Load(), "a mirror on the current ring was detached")

				// The next producer appears within the same second.
				require.NoError(t, w.Close())
				w = f.ring(t)
				defer func() { _ = w.Close() }()
				f.reconcile(t, "m0")
				f.reconcile(t, "m1")
				assert.Equal(t, int32(2), f.opener.opens.Load(), "the source stayed on a replaced ring")
				assert.Equal(t, int32(2), f.opener.detaches.Load())
				if name == "video" {
					f.onRing(t, "m0", w, 5000)
					f.onRing(t, "m1", w, 5001)
				}
			})
		}
	}
}

// A producer that restarts twice within a second has two rings under one
// origin timestamp. A source opened on the first with that timestamp has
// to leave it all the same, and stays where it is while the ring does.
func TestSource_ARingReplacedWithinTheOriginsSecondIsReopened(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	flows := map[string][2]string{"video": {videoID, sharedFlowVideoDef}, "audio": {audioID, sharedFlowAudioDef}}
	for name, flow := range flows {
		t.Run(name, func(t *testing.T) {
			f := newRingFixture(t, flow[0], flow[1], mxlv1alpha1.ProviderTCP, now)
			w := f.ring(t)
			for range 2 {
				f.reconcile(t, "m0")
				f.reconcile(t, "m1")
			}
			require.Equal(t, int32(1), f.opener.opens.Load(), "the source left the ring it is on")

			// Gone: nothing to reopen until the next ring is there.
			require.NoError(t, w.Close())
			f.reconcile(t, "m0")
			require.Equal(t, int32(1), f.opener.opens.Load())

			w = f.ring(t)
			defer func() { _ = w.Close() }()
			f.reconcile(t, "m0")
			f.reconcile(t, "m1")
			assert.Equal(t, int32(2), f.opener.opens.Load(), "the source stayed on a replaced ring")
			if name == "video" {
				f.onRing(t, "m0", w, 5000)
				f.onRing(t, "m1", w, 5001)
			}
		})
	}
}

// libmxl takes a ring for a replaced one while its file's inode is not the
// recorded one. Where that never matches, reopening on it would not end.
func TestSource_ARingLibmxlNeverTakesForCurrentIsNotReopened(t *testing.T) {
	f := newRingFixture(t, audioID, sharedFlowAudioDef, mxlv1alpha1.ProviderTCP, time.Now().Truncate(time.Second))
	w := f.ring(t)
	defer func() { _ = w.Close() }()
	data := filepath.Join(f.opener.h.DomainPath(), audioID+".mxl-flow", "data")
	b, err := os.ReadFile(data)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(data+".new", b, 0o644))
	require.NoError(t, os.Rename(data+".new", data))
	for range 3 {
		f.reconcile(t, "m0")
	}
	require.ErrorIs(t, f.entry("m0").shared.probeRing(), mxl.ErrFlowInvalid)
	assert.Equal(t, int32(1), f.opener.opens.Load(), "the source is reopened on every reconcile")
}

// libmxl gives a second provider's source the reader the first one holds,
// whatever ring is in the directory by then, and the first may leave.
func TestSource_ASourceOpenedBesideAnOldReaderIsReopened(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	f := newRingFixture(t, videoID, sharedFlowVideoDef, mxlv1alpha1.ProviderVerbs, now.Add(-time.Minute))
	old := f.ring(t)
	f.reconcile(t, "m0")
	require.NoError(t, old.Close())
	w := f.ring(t)
	defer func() { _ = w.Close() }()
	f.reconcile(t, "m1")
	f.delete(t, "m0")
	f.rotate(t, videoID, now.Add(time.Second))
	f.reconcile(t, "m1")
	f.reconcile(t, "m1")
	f.onRing(t, "m1", w, 5000)
}

// The producer restarts while one mirror opens the source, and another
// mirror opens it as well meanwhile.
func TestSource_ARingReplacedDuringConcurrentOpensIsReopened(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	f := newRingFixture(t, videoID, sharedFlowVideoDef, mxlv1alpha1.ProviderTCP, now.Add(-time.Minute))
	old := f.ring(t)
	var w *mxl.Writer
	open, calls := newReader, 0
	t.Cleanup(func() { newReader = open })
	newReader = func(i *mxl.Instance, id string) (*mxl.Reader, error) {
		r, err := open(i, id)
		if calls++; calls == 1 {
			_ = old.Close()
			w = f.ring(t)
			f.reconcile(t, "m1")
		}
		return r, err
	}
	f.reconcile(t, "m0")
	defer func() { _ = w.Close() }()
	f.rotate(t, videoID, now.Add(time.Second))
	for range 2 {
		f.reconcile(t, "m0")
		f.reconcile(t, "m1")
	}
	f.onRing(t, "m0", w, 5000)
	f.onRing(t, "m1", w, 5001)
}

// A producer can take over the ring of one that died. A mirror attached
// after that must not send the dead one's samples.
func TestSource_AKeptRingsNewProducerMovesTheStart(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	f := newRingFixture(t, audioID, sharedFlowAudioDef, mxlv1alpha1.ProviderTCP, now.Add(-time.Minute))
	w := f.ring(t)
	defer func() { _ = w.Close() }()
	writeRun(t, w, 100_480, 480, 1)
	f.reconcile(t, "m0")
	s := f.entry("m0").shared
	require.EqualValues(t, 100_000, s.producerFrom.Load())
	head := uint64(100_480)
	for ; head < 100_000+s.maxBatch; head += 480 {
		writeRun(t, w, head+480, 480, 1)
	}
	f.rotate(t, audioID, now.Add(time.Second))
	f.reconcile(t, "m0")
	require.Same(t, s, f.entry("m0").shared)
	assert.Equal(t, head, s.producerFrom.Load())
}

// A mirror can be connected before the producer's first sample. The first
// index is then no distance the reader fell behind, and the zeros in
// front of it are not sent.
func TestRunSampleTransferLoop_ConnectedBeforeTheFirstSample(t *testing.T) {
	const first = 80_000_000_000_000
	h := &headScript{heads: []uint64{0, 0, first + 480, first + 960}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	_, stop := runSampleLoopFrom(first, h.probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, time.Second, tr)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) == 2 }, time.Second, time.Millisecond)
	stop()
	posted, _ := link.snapshot()
	assert.Equal(t, []sampleXfer{{head: first + 480, count: 480}, {head: first + 960, count: 480}}, posted)
	assert.Zero(t, tr.skipped)
	assert.Zero(t, tr.agedOuts)
}
