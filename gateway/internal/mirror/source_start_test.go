package mirror

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/qvest-digital/go-mxl/mxl"
)

// writeRun commits count samples ending at end, every byte of them b.
func writeRun(t *testing.T, w *mxl.Writer, end uint64, count int, b byte) {
	t.Helper()
	sa, err := w.OpenSamples(end, count)
	require.NoError(t, err)
	for ch := range sa.ChannelCount {
		x, y, err := sa.ChannelFragments(ch)
		require.NoError(t, err)
		copy(x, bytes.Repeat([]byte{b}, len(x)))
		copy(y, bytes.Repeat([]byte{b}, len(y)))
	}
	require.NoError(t, sa.Commit())
}

// readRun returns the first channel of the count samples ending at end.
func readRun(t *testing.T, r *mxl.Reader, end uint64, count int) []byte {
	t.Helper()
	v, err := r.GetSamplesNonBlocking(end, count)
	require.NoError(t, err)
	x, y, err := v.ChannelFragments(0)
	require.NoError(t, err)
	return append(bytes.Clone(x), y...)
}

// A producer that is created again writes into a new ring while the
// gateway still connects its targets. The copy gets all it wrote
// meanwhile, and none of the zeros the new ring holds before that: they
// would land on what the previous producer left in the copy. Both
// mirrors of a flow into one node start at the same sample, whichever
// connects first.
func TestRunSampleTransferLoop_StartsAtTheProducersFirstSample(t *testing.T) {
	open := func() (*mxl.Writer, *mxl.Reader) {
		inst, err := mxl.NewInstance(t.TempDir(), "")
		require.NoError(t, err)
		t.Cleanup(func() { _ = inst.Close() })
		w, _, err := inst.NewWriter(sharedFlowAudioDef)
		require.NoError(t, err)
		t.Cleanup(func() { _ = w.Close() })
		r, err := inst.NewReader("8c3e0b5f-6a1d-4f2e-b7c9-1d4a2e6f8b03")
		require.NoError(t, err)
		t.Cleanup(func() { _ = r.Close() })
		return w, r
	}
	source, sourceReader := open()
	target, targetReader := open()
	window, err := sourceReader.GetMaxReadLengthSamples()
	require.NoError(t, err)

	const old, first = 100_000, 100_100 // the last and the first sample's index
	writeRun(t, target, old, 480, 1)
	head := uint64(first)
	for ; head+48 < first+window/2; head += 48 {
		writeRun(t, source, head+48, 48, 2)
	}

	from, err := producerStart(sourceReader, window, mxl.Rational{Num: 48000, Den: 1})
	require.NoError(t, err)
	require.EqualValues(t, first, from)

	flow := &sharedFlow{}
	for range 2 {
		var starts []uint64
		transfer := func(end uint64, count int) (uint64, error) {
			starts = append(starts, end-uint64(count))
			if sa, err := target.OpenSamples(end, count); err == nil {
				v, err := sourceReader.GetSamplesNonBlocking(end, count)
				require.NoError(t, err)
				for ch := range sa.ChannelCount {
					dx, dy, err := sa.ChannelFragments(ch)
					require.NoError(t, err)
					sx, sy, err := v.ChannelFragments(ch)
					require.NoError(t, err)
					payload := append(bytes.Clone(sx), sy...)
					copy(dy, payload[copy(dx, payload):])
				}
				require.NoError(t, sa.Cancel())
			}
			_, _ = flow.commitSamples(target, end, count, nil)
			return uint64(count) * 8, nil
		}
		h := &headScript{heads: []uint64{head - 48, head}}
		link := func() error { return nil }
		tr := &recordingTracker{}
		_, stop := runSampleLoopFrom(from, h.probe, transfer, link, 48, window, time.Second, tr)
		require.Eventually(t, func() bool {
			got, _ := tr.snapshot()
			return len(got) == int(head-first)/48
		}, 5*time.Second, time.Millisecond)
		stop()
		assert.EqualValues(t, first, starts[0])
		assert.Zero(t, tr.skippedSnapshot())
	}

	assert.NotContains(t, readRun(t, targetReader, head, int(head-first)), byte(0), "silence where the producer wrote")
	assert.Equal(t, bytes.Repeat([]byte{1}, 480*4), readRun(t, targetReader, old, 480), "the previous producer's samples")
}

// A producer that keeps its flow open and writes nothing has nothing to
// send, however often its targets connect: its ring sent again would
// look like progress to the watchdogs on both sides.
func TestRunSampleTransferLoop_SendsNothingWhileTheHeadStands(t *testing.T) {
	// The head moves once, by less than a batch.
	h := &headScript{heads: []uint64{5000, 5048}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	_, stop := runSampleLoopFrom(1000, h.probe,
		link.transferSamples, link.makeProgress, 480, testReadableWindow, time.Second, tr)
	require.Eventually(t, func() bool { return len(tr.headSnapshot()) > 5 }, time.Second, time.Millisecond)
	stop()
	posted, _ := link.snapshot()
	assert.Empty(t, posted)
}

// A target that connects once the producer's first samples have left the
// ring gets what can still be read, and that does not count as the reader
// falling behind.
func TestRunSampleTransferLoop_StartsWithinTheReadableWindow(t *testing.T) {
	const window, batch = 9600, 480
	h := &headScript{heads: []uint64{100_000, 100_480}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	_, stop := runSampleLoopFrom(1000, h.probe, link.transferSamples, link.makeProgress, batch, window, time.Second, tr)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) > 2 }, time.Second, time.Millisecond)
	stop()
	posted, _ := link.snapshot()
	assert.EqualValues(t, 100_480-backlogWindow(window-batch)+batch, posted[0].head)
	assert.Zero(t, tr.skippedSnapshot())
}

// A ring that holds samples as far back as it can be read may be one the
// producer took over: only what follows is known to be its own.
func TestProducerStart_OfARingWithoutZerosIsTheHead(t *testing.T) {
	inst, err := mxl.NewInstance(t.TempDir(), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	w, _, err := inst.NewWriter(sharedFlowAudioDef)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	r, err := inst.NewReader("8c3e0b5f-6a1d-4f2e-b7c9-1d4a2e6f8b03")
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	window, err := r.GetMaxReadLengthSamples()
	require.NoError(t, err)

	head := uint64(100_000)
	for ; head < 100_000+2*window; head += 480 {
		writeRun(t, w, head, 480, 1)
	}
	from, err := producerStart(r, window, mxl.Rational{Num: 48000, Den: 1})
	require.NoError(t, err)
	assert.Equal(t, head-480, from)
}

// A page of the ring that cannot be read faults. The gateway goes on and
// the flow starts at the head.
func TestProducerStart_SurvivesAnUnreadablePage(t *testing.T) {
	dir := t.TempDir()
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })
	w, _, err := inst.NewWriter(sharedFlowAudioDef)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	const id = "8c3e0b5f-6a1d-4f2e-b7c9-1d4a2e6f8b03"
	r, err := inst.NewReader(id)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	window, err := r.GetMaxReadLengthSamples()
	require.NoError(t, err)
	writeRun(t, w, 100_000, 480, 1)
	require.NoError(t, os.Truncate(filepath.Join(dir, id+".mxl-flow", "channels"), 0))

	from, err := producerStart(r, window, mxl.Rational{Num: 48000, Den: 1})
	require.Error(t, err)
	assert.EqualValues(t, 100_000, from)
}

func TestLeadingZeroSamples(t *testing.T) {
	assert.EqualValues(t, 0, leadingZeroSamples([]byte{0, 0, 0, 1}))
	assert.EqualValues(t, 1, leadingZeroSamples([]byte{0, 0, 0, 0, 0, 0, 1, 0}))
	assert.EqualValues(t, 2, leadingZeroSamples(make([]byte, 8)))
	assert.EqualValues(t, 3, leadingZeroSamples(make([]byte, 8), []byte{0, 0, 0, 0, 1, 0, 0, 0}))
}
