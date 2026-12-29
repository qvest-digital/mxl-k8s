package mirror

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/qvest-digital/go-mxl/fabrics"
	"github.com/qvest-digital/go-mxl/mxl"
)

// sampleXfer records one transferSamples(headIndex, count) call so the
// source-loop tests can assert the exact runs that were sent.
type sampleXfer struct {
	head  uint64
	count int
}

// fakeSampleLink is fakeLink for sample batches.
type fakeSampleLink struct {
	t        *testing.T
	notReady int
	hold     func(end uint64)
	postErr  func(n int) error

	mu          sync.Mutex
	outstanding bool
	current     uint64
	pending     int
	posted      []sampleXfer
	progress    int
}

func (f *fakeSampleLink) transferSamples(end uint64, count int) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.postErr != nil {
		if err := f.postErr(len(f.posted)); err != nil {
			f.posted = append(f.posted, sampleXfer{end, count})
			return 0, err
		}
	}
	if f.outstanding {
		f.t.Errorf("batch ending %d posted while batch ending %d was outstanding", end, f.current)
	}
	f.outstanding, f.current, f.pending = true, end, f.notReady
	f.posted = append(f.posted, sampleXfer{end, count})
	return uint64(count) * 8, nil
}

func (f *fakeSampleLink) makeProgress() error {
	f.mu.Lock()
	hold, end := f.hold, f.current
	f.mu.Unlock()
	if hold != nil {
		hold(end)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.progress++
	if f.pending > 0 {
		f.pending--
		return fabrics.ErrNotReady
	}
	f.outstanding = false
	return nil
}

func (f *fakeSampleLink) snapshot() ([]sampleXfer, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sampleXfer(nil), f.posted...), f.progress
}

// fromHead starts a loop at the head, as over a ring that holds nothing
// before it.
const fromHead = math.MaxUint64

// runSampleLoop starts runSampleTransferLoop over the ring of a producer
// whose first sample was at index 0, with a 1 ms poll, and
// returns a stop function that cancels it and waits for it.
func runSampleLoop(probe RuntimeProbe, transfer SampleTransferFunc, progress ProgressFunc, xferBatch, window uint64, interval time.Duration, tr progressTracker) (done chan struct{}, stop func()) {
	return runSampleLoopFrom(0, probe, transfer, progress, xferBatch, window, interval, tr)
}

func runSampleLoopFrom(from uint64, probe RuntimeProbe, transfer SampleTransferFunc, progress ProgressFunc, xferBatch, window uint64, interval time.Duration, tr progressTracker) (done chan struct{}, stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done = make(chan struct{})
	noWait := func(uint64) time.Duration { return 0 }
	go runSampleTransferLoop(ctx, done, "flow-audio", probe, func() uint64 { return from }, transfer, progress, progress, xferBatch, window, noWait,
		time.Millisecond, interval, tr)
	return done, func() {
		cancel()
		<-done
	}
}

// Each transfer is one full batch, sent once it is due: the loop waits
// for the producer to commit the whole batch, as runContinuous in
// tools/mxl-fabrics-demo/demo.cpp transfers maxSyncBatchSizeHint samples
// and then sleeps until the next index.
func TestRunSampleTransferLoop_SendsFullBatchesWhenDue(t *testing.T) {
	h := &headScript{heads: []uint64{1000, 1096, 1192, 1288, 1384, 1480}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	var mu sync.Mutex
	var due []uint64
	untilIndex := func(index uint64) time.Duration {
		mu.Lock()
		due = append(due, index)
		mu.Unlock()
		return 0
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go runSampleTransferLoop(ctx, done, "flow-audio", h.probe, func() uint64 { return fromHead }, link.transferSamples, link.makeProgress, link.makeProgress,
		480, testReadableWindow, untilIndex, time.Millisecond, time.Second, tr)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) == 1 }, time.Second, time.Millisecond)
	time.Sleep(10 * time.Millisecond)
	cancel()
	<-done

	posted, _ := link.snapshot()
	assert.Equal(t, []sampleXfer{{head: 1480, count: 480}}, posted, "a batch the producer is still filling is not sent")
	assert.Equal(t, uint64(480*8), tr.bytes)
	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, due)
	assert.Equal(t, uint64(1480), due[0], "the loop waits until the batch ending at 1480 is due")
}

// A delta larger than one batch goes as one batch per transfer, each
// driven to completion before the next is posted, as runContinuous in
// tools/mxl-fabrics-demo/demo.cpp does.
func TestRunSampleTransferLoop_SendsOneBatchAtATime(t *testing.T) {
	h := &headScript{heads: []uint64{0, 1440}}
	link := &fakeSampleLink{t: t, notReady: 2}
	tr := &recordingTracker{}
	_, stop := runSampleLoop(h.probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, time.Second, tr)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) == 3 }, time.Second, time.Millisecond)
	stop()

	posted, progress := link.snapshot()
	assert.Equal(t, []sampleXfer{{480, 480}, {960, 480}, {1440, 480}}, posted)
	assert.Equal(t, 1+3*3, progress, "one call to connect, then two not-ready answers and one completion per batch")
	assert.Zero(t, tr.skippedSnapshot())
}

// A producer that stops inside a batch leaves less than a batch, and no
// later commit completes it. Kept back, it is missing at the end of the
// copy until the next producer writes past it, and silence from then on.
func TestRunSampleTransferLoop_SendsTheRestOnceTheProducerStops(t *testing.T) {
	// 10 ms at 44.1, 48 and 96 kHz.
	for _, batch := range []uint64{441, 480, 960} {
		t.Run(fmt.Sprint(batch), func(t *testing.T) {
			const interval = 10 * time.Millisecond
			var head atomic.Uint64
			head.Store(batch)
			probe := func() (uint64, error) { return head.Load(), nil }
			end := 3*batch + 40
			var restAt atomic.Pointer[time.Time]
			link := &fakeSampleLink{t: t, hold: func(e uint64) {
				if now := time.Now(); e == end {
					restAt.CompareAndSwap(nil, &now)
				}
			}}
			tr := &recordingTracker{}
			_, stop := runSampleLoop(probe, link.transferSamples, link.makeProgress, batch, testReadableWindow, interval, tr)
			defer stop()
			require.Eventually(t, func() bool { return len(tr.headSnapshot()) > 1 }, time.Second, time.Millisecond)
			stopped := time.Now()
			head.Store(end)
			require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) == 4 }, time.Second, time.Millisecond,
				"the samples after the last whole batch are not sent")
			probes := len(tr.headSnapshot())
			require.Eventually(t, func() bool { return len(tr.headSnapshot()) > probes+5 }, time.Second, time.Millisecond)

			posted, _ := link.snapshot()
			assert.Equal(t, []sampleXfer{{batch, int(batch)}, {2 * batch, int(batch)}, {3 * batch, int(batch)}, {end, 40}}, posted, "sent once, up to the head")
			assert.GreaterOrEqual(t, restAt.Load().Sub(stopped), 2*interval, "a producer still writing gets whole batches")
		})
	}
}

// A producer that pauses inside a batch and goes on in the same ring,
// its head stepping back in between, leaves a copy without a gap: what
// follows starts where the short run ended.
func TestRunSampleTransferLoop_GoesOnAfterAPauseWithoutAGap(t *testing.T) {
	var head atomic.Uint64
	probe := func() (uint64, error) { return head.Load(), nil }
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	_, stop := runSampleLoop(probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, 2*time.Millisecond, tr)
	defer stop()
	sentUpTo := func(end uint64) {
		t.Helper()
		require.Eventually(t, func() bool {
			got, _ := tr.snapshot()
			return len(got) > 0 && got[len(got)-1] == end
		}, time.Second, time.Millisecond, "nothing sent up to %d", end)
	}
	probed := func(n int) {
		t.Helper()
		from := len(tr.headSnapshot())
		require.Eventually(t, func() bool { return len(tr.headSnapshot()) > from+n }, time.Second, time.Millisecond)
	}
	probed(1)
	head.Store(1000)
	sentUpTo(1000)
	head.Store(900)
	probed(10)
	head.Store(4100)
	sentUpTo(4100)
	stop()

	posted, _ := link.snapshot()
	var end uint64
	for _, x := range posted {
		assert.Equal(t, end, x.head-uint64(x.count), "a run starts where the one before it ended")
		end = x.head
	}
	assert.EqualValues(t, 4100, end)
	assert.Zero(t, tr.skippedSnapshot())
}

// A batch that completes after its interval is counted late and the
// next batch starts where it ended, as runContinuous in
// tools/mxl-fabrics-demo/demo.cpp continues at headIndex + batchSize.
// Nothing is skipped.
func TestRunSampleTransferLoop_LateBatchIsFollowedByTheNextBatch(t *testing.T) {
	var head atomic.Uint64
	head.Store(0)
	probe := func() (uint64, error) { return head.Load(), nil }
	link := &fakeSampleLink{t: t}
	link.hold = func(end uint64) {
		if end == 480 && head.Load() == 480 {
			time.Sleep(20 * time.Millisecond)
			head.Store(1440)
		}
	}
	tr := &recordingTracker{}
	_, stop := runSampleLoop(probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, 5*time.Millisecond, tr)
	require.Eventually(t, func() bool { return len(tr.headSnapshot()) > 1 }, time.Second, time.Millisecond)
	head.Store(480)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) >= 3 }, time.Second, time.Millisecond)
	stop()

	posted, _ := link.snapshot()
	assert.Equal(t, []sampleXfer{{480, 480}, {960, 480}, {1440, 480}}, posted[:3])
	assert.Zero(t, tr.skippedSnapshot(), "a late batch skips nothing")
	tr.mu.Lock()
	defer tr.mu.Unlock()
	assert.Equal(t, 1, tr.late)
	assert.Zero(t, tr.agedOuts, "a late batch is not the reader ageing out")
}

// Samples are skipped only once they have left the readable window,
// where runContinuous in tools/mxl-fabrics-demo/demo.cpp, told it is
// too late, jumps to the head.
func TestRunSampleTransferLoop_RecordsSkippedSamplesWhenLapped(t *testing.T) {
	// The counter behind mxl_gateway_mirror_skipped_samples_total: the
	// only signal separating "the target received this" from "the
	// target's head moved over it".
	const xferBatch = 480
	const window = uint64(48000)
	h := &headScript{heads: []uint64{480, 100480}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	_, stop := runSampleLoop(h.probe, link.transferSamples, link.makeProgress, xferBatch, window, time.Second, tr)
	require.Eventually(t, func() bool { return tr.skippedSnapshot() > 0 }, time.Second, time.Millisecond)
	stop()

	// The window less one batch of slack stays readable, so everything
	// before head-(window-xferBatch) is abandoned.
	assert.Equal(t, 100000-(window-xferBatch), tr.skippedSnapshot())
	_, agedOuts := tr.snapshot()
	assert.Positive(t, agedOuts)
}

func TestRunSampleTransferLoop_DroppedTargetStopsTheLoop(t *testing.T) {
	h := &headScript{heads: []uint64{0, 480}}
	link := &fakeSampleLink{t: t}
	tr := &recordingTracker{}
	var calls atomic.Int32
	progress := func() error {
		if calls.Add(1) == 1 {
			return nil // connected
		}
		return mxl.ErrInterrupted
	}
	done, stop := runSampleLoop(h.probe, link.transferSamples, progress, 480, testReadableWindow, time.Second, tr)
	defer stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the loop kept running against a dropped target")
	}
	assert.Equal(t, []bool{true}, tr.droppedSnapshot())
}

// A batch the target is not ready for is offered again; one the
// initiator rejects for good gives the target up.
func TestRunSampleTransferLoop_PostFailures(t *testing.T) {
	h := &headScript{heads: []uint64{0, 480}}
	link := &fakeSampleLink{t: t, postErr: func(n int) error {
		if n == 0 {
			return fabrics.ErrNotReady
		}
		return nil
	}}
	tr := &recordingTracker{}
	_, stop := runSampleLoop(h.probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, time.Second, tr)
	require.Eventually(t, func() bool { got, _ := tr.snapshot(); return len(got) == 1 }, time.Second, time.Millisecond)
	stop()
	posted, _ := link.snapshot()
	assert.Equal(t, []sampleXfer{{480, 480}, {480, 480}}, posted, "the same batch is offered again")
	assert.Empty(t, tr.droppedSnapshot())

	link = &fakeSampleLink{t: t, postErr: func(int) error { return fmt.Errorf("count too large: %w", mxl.ErrInvalidArg) }}
	tr = &recordingTracker{}
	h = &headScript{heads: []uint64{0, 480}}
	done, stop := runSampleLoop(h.probe, link.transferSamples, link.makeProgress, 480, testReadableWindow, time.Second, tr)
	defer stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the loop kept running after a rejected post")
	}
	assert.Equal(t, []bool{false}, tr.droppedSnapshot())
}

func TestRunSampleTransferLoop_CtxCancelExitsDuringIdle(t *testing.T) {
	probe := func() (uint64, error) { return 500, nil }
	transfer := func(uint64, int) (uint64, error) {
		t.Error("no transfer expected on an idle flow")
		return 0, nil
	}
	_, stop := runSampleLoop(probe, transfer, func() error { return nil }, 480, testReadableWindow, time.Second, &recordingTracker{})
	stopped := make(chan struct{})
	go func() { stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("loop did not honour ctx cancel on an idle flow")
	}
}

// sampleCommit records one commit(headIndex, count) call so the
// target-loop tests can assert the runs handed to the writer.
type sampleCommit struct {
	head  uint64
	count int
}

func TestRunTargetSampleProgressLoop_CommitsArrivedSampleRuns(t *testing.T) {
	// Two sample runs arrive in order, then ErrNotReady, then cancel.
	// The loop must commit both runs with their exact (head, count) and
	// the idle sleep must not swallow the cancel.
	var seq atomic.Int32
	read := func() (uint64, int, error) {
		switch seq.Add(1) {
		case 1:
			return 100, 480, nil
		case 2:
			return 580, 480, nil
		default:
			return 0, 0, fabrics.ErrNotReady
		}
	}

	var mu sync.Mutex
	var commits []sampleCommit
	commit := func(head uint64, count int) error {
		mu.Lock()
		commits = append(commits, sampleCommit{head, count})
		mu.Unlock()
		return nil
	}
	commitsSnap := func() []sampleCommit {
		mu.Lock()
		defer mu.Unlock()
		out := make([]sampleCommit, len(commits))
		copy(out, commits)
		return out
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	fatal := atomic.Int32{}
	go runTargetSampleProgressLoop(ctx, done, read, commit, func() { fatal.Add(1) }, nil)

	require.Eventually(t, func() bool { return len(commitsSnap()) == 2 },
		time.Second, time.Millisecond, "expected both arrived sample runs to commit")

	cancel()
	<-done

	assert.Equal(t, []sampleCommit{{100, 480}, {580, 480}}, commitsSnap())
	assert.Zero(t, fatal.Load(),
		"a clean ctx cancel must not look like a fatal target error")
}

func TestRunTargetSampleProgressLoop_FatalExitsAndCallsOnFatalOnce(t *testing.T) {
	// ReadSamples returns a non-ErrNotReady error once. The loop must
	// exit, close done, and invoke onFatal exactly once; a second call
	// would race two fabric rebuilds against the same writer.
	read := func() (uint64, int, error) {
		return 0, 0, errors.New("EFI_RXMSG dropped, target dead")
	}
	commit := func(uint64, int) error {
		t.Fatal("commit must not run on a fatal read error")
		return nil
	}
	fatalCalls := atomic.Int32{}

	done := make(chan struct{})
	go runTargetSampleProgressLoop(context.Background(), done, read, commit, func() { fatalCalls.Add(1) }, nil)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("loop did not exit on fatal error")
	}
	assert.Equal(t, int32(1), fatalCalls.Load(), "onFatal must fire exactly once")
}

func TestRunTargetSampleProgressLoop_CommitErrorIsLoggedButLoopContinues(t *testing.T) {
	// A commit-side error (e.g. OpenSamples busy under load) must not
	// exit the loop nor look fatal; the next read may surface the next
	// run.
	var seq atomic.Int32
	read := func() (uint64, int, error) {
		switch seq.Add(1) {
		case 1:
			return 1, 64, nil
		case 2:
			return 65, 64, nil
		default:
			return 0, 0, fabrics.ErrNotReady
		}
	}
	commitCalls := atomic.Int32{}
	commit := func(uint64, int) error {
		commitCalls.Add(1)
		return errors.New("transient OpenSamples")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go runTargetSampleProgressLoop(ctx, done, read, commit,
		func() { t.Error("commit failure must not be reported as fatal") }, nil)

	require.Eventually(t, func() bool { return commitCalls.Load() >= 2 },
		time.Second, time.Millisecond)
	cancel()
	<-done
}

func TestRunTargetSampleProgressLoop_DuplicateArrivalIsDroppedNotRetried(t *testing.T) {
	// A source that retransmits or overlaps a range produces an
	// arrival whose index does not strictly advance the writer's
	// last committed index; libmxl rejects the OpenSamples with
	// invalid argument, and the arrival's bytes are already in the
	// ring. Parking on that arrival -- retrying a commit that can
	// never succeed -- stalls the ingress and starves the
	// initiator's send queue to the rate at which the loop gives up
	// on one entry. The loop must drop the arrival and keep reading:
	// the next arrival is the one that moves the flow.
	var seq atomic.Int32
	read := func() (uint64, int, error) {
		switch seq.Add(1) {
		case 1:
			return 480, 480, nil // committed normally
		case 2:
			return 480, 480, nil // retransmission of the same range
		case 3:
			return 960, 480, nil // the next range: must still be read
		default:
			return 0, 0, fabrics.ErrNotReady
		}
	}
	committed := make(chan uint64, 3)
	commit := func(head uint64, _ int) error {
		if head == 480 && len(committed) > 0 {
			// The second arrival for the same range is the
			// already-committed one: wrap the real error shape.
			return fmt.Errorf("OpenSamples(%d,480): %w: %w", head, errSamplesAlreadyCommitted, mxl.ErrInvalidArg)
		}
		committed <- head
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go runTargetSampleProgressLoop(ctx, done, read, commit,
		func() { t.Error("a duplicate arrival must not be reported as fatal") }, nil)

	// The first and third arrivals commit; the duplicate between
	// them is consumed without a commit and without exiting.
	require.Eventually(t, func() bool { return len(committed) == 2 },
		2*time.Second, time.Millisecond)
	select {
	case <-done:
		t.Fatal("loop exited on a duplicate arrival")
	default:
	}
	cancel()
	<-done
	assert.Equal(t, uint64(480), <-committed)
	assert.Equal(t, uint64(960), <-committed)
}

func TestRunTargetSampleProgressLoop_CtxCancelExitsDuringIdle(t *testing.T) {
	read := func() (uint64, int, error) { return 0, 0, fabrics.ErrNotReady }
	commit := func(uint64, int) error { return nil }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go runTargetSampleProgressLoop(ctx, done, read, commit,
		func() { t.Error("ctx cancel must not look fatal") }, nil)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("loop did not honour ctx cancel during idle sleep")
	}
}

func TestRunTargetSampleProgressLoop_NilOnFatalDoesNotPanic(t *testing.T) {
	// A nil onFatal would be a caller bug, but a panic in the goroutine
	// would crash the gateway; the loop must guard against it.
	read := func() (uint64, int, error) { return 0, 0, errors.New("fatal") }
	commit := func(uint64, int) error { return nil }

	done := make(chan struct{})
	go runTargetSampleProgressLoop(context.Background(), done, read, commit, nil, nil)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("loop did not exit on fatal read with nil onFatal")
	}
}

func TestRunTargetSampleProgressLoop_TracksOnlySuccessfulCommits(t *testing.T) {
	// The flusher reads commits + lastCommitAt to decide Ready vs
	// Degraded; the loop must hand only successful commits to the
	// tracker. A run whose commit errored must not be recorded, or the
	// flusher would report fresh progress while the consumer's flow is
	// missing samples.
	var seq atomic.Int32
	read := func() (uint64, int, error) {
		switch seq.Add(1) {
		case 1:
			return 100, 48, nil
		case 2:
			return 148, 48, nil
		case 3:
			return 196, 48, nil
		default:
			return 0, 0, fabrics.ErrNotReady
		}
	}
	commit := func(head uint64, _ int) error {
		if head == 148 {
			return errors.New("transient OpenSamples")
		}
		return nil
	}

	tracker := &recordingCommitTracker{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go runTargetSampleProgressLoop(ctx, done, read, commit, func() {}, tracker)

	require.Eventually(t, func() bool { return len(tracker.snapshot()) >= 2 },
		time.Second, time.Millisecond)

	cancel()
	<-done

	assert.Equal(t, []uint64{100, 196}, tracker.snapshot(),
		"the tracker must observe only commits that succeeded; recording the failed 148 "+
			"would let the flusher report progress the consumer never received")
}
