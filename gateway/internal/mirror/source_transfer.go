package mirror

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/qvest-digital/go-mxl/fabrics"
	"github.com/qvest-digital/go-mxl/mxl"
)

// A mirror's transfer loop posts one transfer and calls MakeProgress
// until it stops returning not-ready, as libmxl-fabrics requires before
// the transfer counts as complete. Nothing else is posted meanwhile:
// grains and samples the producer commits while a transfer is
// outstanding wait in the ring, and the next transfer starts where the
// last one ended, as in tools/mxl-fabrics-demo/demo.cpp. A transfer
// that completes after its interval is counted late and changes
// nothing else. Grains are skipped only once the reader can no longer
// hand them out or the loop trails the head by more than maxMirrorLag,
// samples only once they have left the readable window.

// progressTimeout is how long one blocking MakeProgress call waits.
const progressTimeout = 10 * time.Millisecond

// abandonAfter is how long a transfer may stay outstanding before the
// target is treated as lost and added again.
const abandonAfter = 2 * time.Second

// errTargetLost reports a transfer whose target cannot be reached
// through this initiator any more.
var errTargetLost = errors.New("target lost")

// errEvicted marks a lost target the initiator no longer holds: a
// connection-oriented initiator answers interrupted to a non-blocking
// progress call once it has evicted its last target.
var errEvicted = errors.New("evicted by the initiator")

// sourceReadTimeout is how long one read of the source ring waits for
// a grain, as in runDiscrete in tools/mxl-fabrics-demo/demo.cpp. A
// stopped loop notices its context once the read returns, so stopping
// a mirror takes up to this long.
const sourceReadTimeout = 200 * time.Millisecond

// errPost wraps a failed TransferGrain or TransferSamples call, so the
// loop tells it apart from a grain the reader cannot hand out yet.
var errPost = errors.New("post transfer")

// grainSource is the part of mxl.Reader the grain transfer reads.
type grainSource interface {
	GetGrainSlice(index uint64, minValidSlices uint16, timeout time.Duration) (mxl.Grain, error)
}

// grainSender is the part of fabrics.Initiator the grain transfer
// writes to.
type grainSender interface {
	TransferGrain(grainIdx uint64, startSlice, endSlice uint16) error
}

// newGrainTransfer is the TransferFunc of a discrete (video or data)
// flow. perSlice is the payload of one slice across all planes, batch
// the slices a video grain's first batch waits for and each later one
// adds, zero for the whole grain.
//
// A video grain goes in batches as its slices become valid, each read
// and transferred from where the last one ended, as runDiscrete in
// tools/mxl-fabrics-demo/demo.cpp does, so the target can receive the
// first lines of a frame before the producer has written the rest.
func newGrainTransfer(src grainSource, dst grainSender, data bool, perSlice uint64, batch uint16) TransferFunc {
	post := func(idx uint64, start, end uint16) (uint64, error) {
		if err := dst.TransferGrain(idx, start, end); err != nil {
			return 0, fmt.Errorf("%w: %w", errPost, err)
		}
		return uint64(end-start) * perSlice, nil
	}
	return func(idx uint64, start uint16) (grainStep, error) {
		grain, err := readForTransfer(src, idx, data, batchEnd(start, batch))
		if err != nil {
			return grainStep{next: start}, err
		}
		switch {
		case grain.Invalid():
			// Its slot holds no picture, so only the header goes, which
			// the target commits invalid.
			bytes, err := post(idx, 0, 0)
			return grainStep{bytes: bytes, invalid: true}, err
		case data:
			// A data grain's valid slices are its length.
			bytes, err := post(idx, 0, grain.ValidSlices)
			return grainStep{bytes: bytes}, err
		}
		end := max(grain.ValidSlices, start)
		bytes, err := post(idx, start, end)
		if err != nil || end >= grain.TotalSlices {
			return grainStep{bytes: bytes}, err
		}
		return grainStep{next: end, bytes: bytes}, nil
	}
}

// batchEnd is the valid slices a read starting at start waits for:
// batch more, or the whole grain for a zero batch. libmxl caps it at the
// grain's slice count.
func batchEnd(start, batch uint16) uint16 {
	if batch == 0 || start > mxl.GrainValidSlicesAll-batch {
		return mxl.GrainValidSlicesAll
	}
	return start + batch
}

// readForTransfer reads grain idx as the transfer loop sends it, a video
// grain once it has minValid valid slices. A data grain is read once
// committed at all, with no valid slice too: a writer commits an empty
// one like any other, and a read that waited for a slice would retry it
// until the loop resynced past it, dropping the grains behind it as
// well. A range of no slices still carries the grain's header, which is
// what the target commits from.
//
// The read blocks for up to sourceReadTimeout, as runDiscrete in
// tools/mxl-fabrics-demo/demo.cpp blocks in mxlFlowReaderGetGrainSlice.
func readForTransfer(r grainSource, idx uint64, data bool, minValid uint16) (mxl.Grain, error) {
	if data {
		minValid = mxl.GrainValidSlicesAny
	}
	return r.GetGrainSlice(idx, minValid, sourceReadTimeout)
}

// sliceBytes is the payload of one slice of a discrete flow, summed
// over its planes.
func sliceBytes(cfg mxl.FlowConfig) uint64 {
	var n uint64
	for _, s := range cfg.Discrete.SliceSizes {
		n += uint64(s)
	}
	return n
}

// grainInterval is one grain of rate, or zero for an unusable rate.
func grainInterval(rate mxl.Rational) time.Duration {
	if rate.Num <= 0 || rate.Den <= 0 {
		return 0
	}
	return time.Duration(int64(time.Second) * rate.Den / rate.Num)
}

// initiatorOptions sizes the completion queue of a mirror's initiator
// for the writes one transfer takes. A sample batch is a scatter list
// of up to two entries per channel, where it wraps the ring, plus its
// header, and a provider may post a write per entry. A grain is a
// write per plane, which the default depth holds.
func initiatorOptions(cfg mxl.FlowConfig) string {
	if cfg.Common.Format != mxl.FormatAudio {
		return ""
	}
	return fmt.Sprintf(`{"cqDepth": %d}`, 2*cfg.Continuous.ChannelCount+1)
}

// progressDriver is the part of fabrics.Initiator that drives its
// queues.
type progressDriver interface {
	MakeProgress(timeout time.Duration) error
	MakeProgressNonBlocking() error
}

// progressFuncFor drives the initiator the way its interface allows:
// blocking where it reports blocking operations, polling elsewhere.
func progressFuncFor(in progressDriver, caps fabrics.InterfaceCapFlags) ProgressFunc {
	if caps&fabrics.InterfaceCapBlockingOperations == 0 {
		return in.MakeProgressNonBlocking
	}
	return func() error { return in.MakeProgress(progressTimeout) }
}

// awaitTransfer calls progress until it stops returning not-ready, and
// reports whether that took longer than deadline. It returns
// errTargetLost when the target dropped, the initiator failed or
// progress stayed not-ready past abandonAfter, and ctx.Err() once ctx
// is done.
//
// An interrupted progress call is checked with one call of poll, the
// non-blocking variant, which no signal interrupts: a connection-
// oriented initiator answers interrupted to it once it holds no
// target. A reliable-datagram initiator never does, so there only
// abandonAfter detects a lost target.
func awaitTransfer(ctx context.Context, progress, poll ProgressFunc, posted time.Time, deadline time.Duration) (late bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		perr := progress()
		if classifyFabricError(perr) == fabricTransient {
			perr = poll()
		}
		elapsed := time.Since(posted)
		switch kind := classifyFabricError(perr); {
		case perr == nil:
			return deadline > 0 && elapsed > deadline, nil
		case kind == fabricIdle:
			if elapsed > abandonAfter {
				return true, fmt.Errorf("%w: not ready for %s", errTargetLost, elapsed.Round(time.Millisecond))
			}
		case errors.Is(perr, mxl.ErrInterrupted):
			return true, fmt.Errorf("%w: %w: %w", errTargetLost, errEvicted, perr)
		default:
			return true, fmt.Errorf("%w: %w", errTargetLost, perr)
		}
	}
}

// awaitConnected calls progress after AddTarget until the target is
// connected: libmxl-fabrics skips a transfer to a target it has not
// connected yet, with no error, and then reports nothing outstanding.
// It reports whether the target connected within abandonAfter.
func awaitConnected(ctx context.Context, l logr.Logger, progress, poll ProgressFunc, tracker progressTracker) bool {
	if _, err := awaitTransfer(ctx, progress, poll, time.Now(), 0); err != nil {
		if ctx.Err() == nil {
			l.Info("mirror target did not connect", "error", err.Error())
			if errors.Is(err, errEvicted) {
				tracker.recordTargetEvicted()
			}
			tracker.recordDropped(false)
		}
		return false
	}
	return true
}

// wait blocks for d or until ctx is done, and reports whether ctx is
// still live.
func wait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// retryablePost reports whether a failed post leaves the target usable:
// the target not ready for it yet, or the call disturbed.
func retryablePost(err error) bool {
	switch classifyFabricError(err) {
	case fabricIdle, fabricTransient:
		return true
	}
	return false
}

// runTransferLoop transfers the grains of a discrete flow to one
// mirror's target until ctx is canceled or the target is lost. Closes
// done on exit.
//
// makeProgress is the progress call the loop waits in, pollProgress
// its non-blocking variant. poll is how long the loop waits after a
// read or post that failed, interval one grain of the flow, past which
// a transfer counts as late.
func runTransferLoop(
	ctx context.Context,
	done chan struct{},
	flowID string,
	probeRuntime RuntimeProbe,
	transferGrain TransferFunc,
	makeProgress, pollProgress ProgressFunc,
	poll, interval time.Duration,
	tracker progressTracker,
) {
	defer close(done)

	l := ctrl.Log.WithName("transfer").WithValues("flowID", flowID)
	if !awaitConnected(ctx, l, makeProgress, pollProgress, tracker) {
		return
	}

	// Tail the live flow rather than replay grains the producer may
	// already have aged out of the ring.
	head0, err := probeRuntime()
	if err != nil {
		l.Error(err, "initial Runtime")
		return
	}
	lastSent := int64(head0)
	tracker.recordHead(head0, time.Now())

	rec := tracker.source()

	// start is the slice the next batch of grain lastSent+1 starts at.
	var start uint16
	for ctx.Err() == nil {
		head, err := probeRuntime()
		if err != nil {
			l.Error(err, "Runtime")
			wait(ctx, poll)
			continue
		}
		tracker.recordHead(head, time.Now())
		h := int64(head)

		next := lastSent + 1
		if start == 0 && h > maxMirrorLag && lastSent < h-maxMirrorLag {
			// The first probe after attach can report head 0, and a
			// loop held up long enough trails grains the producer has
			// rewritten. Either way only the live head is still sure
			// to be readable.
			if lastSent > 0 {
				l.V(1).Info("mirror fell behind the producer, resyncing to head",
					"lastSent", lastSent, "head", h)
				tracker.recordAgedOut(time.Now())
				tracker.recordPassedOver(unsentResync, uint64(h-next))
			}
			next = h
		}

		step, err := transferGrain(uint64(next), start)
		switch {
		case err == nil:
		case isReaderAgedOut(err):
			l.Info("reader aged out, skipping grains", "fromIndex", next, "toIndex", h)
			tracker.recordAgedOut(time.Now())
			tracker.recordPassedOver(unsentAgedOut, uint64(h-next+1))
			// The read came back too late, and the loop jumps to the
			// head over what the ring overtook.
			rec.Read(err, uint64(next), 1)
			rec.Skipped(uint64(h - next + 1))
			lastSent, start = h, 0
			continue
		case errors.Is(err, errPost) && retryablePost(err):
			// Nothing was posted. Progress is what moves a connecting
			// target on; the grain is offered again.
			_ = makeProgress()
			wait(ctx, poll)
			continue
		case errors.Is(err, errPost):
			l.Error(err, "TransferGrain", "class", classifyFabricError(err).String(), "index", next)
			tracker.recordPostFailed(err)
			tracker.recordDropped(false)
			return
		case errors.Is(err, mxl.ErrTimeout):
			// Not written yet; the read already waited for it. A grain
			// still missing a grace period past its time is the
			// writer's.
			rec.Read(err, uint64(next), 1)
			continue
		default:
			l.V(2).Info("grain not transferable yet", "index", next, "head", h, "error", err.Error())
			rec.Read(err, uint64(next), 1)
			wait(ctx, poll)
			continue
		}
		posted := time.Now()
		late, err := awaitTransfer(ctx, makeProgress, pollProgress, posted, interval)
		// The read that completed the grain is recorded once its
		// transfer is no longer outstanding, so nothing runs between the
		// post and the first progress call; its arrival latency includes
		// the transfer.
		done := step.next == 0
		if done {
			if step.invalid {
				rec.ReadContent(ContentInvalid, uint64(next), 1)
			} else {
				rec.Read(nil, uint64(next), 1)
			}
		}
		if err != nil {
			if ctx.Err() == nil {
				l.Info("lost the mirror target", "index", next, "error", err.Error())
				if errors.Is(err, errEvicted) {
					tracker.recordTargetEvicted()
				}
				tracker.recordDropped(true)
			}
			return
		}
		tracker.recordCompleted(uint64(next), step.bytes, late, time.Now())
		start = step.next
		if done {
			lastSent = next
		}
	}
}

// backlogWindow is how far behind the head a loop may start in a window
// of readable samples: short of all of it, as the head moves on before
// the first batch is sent.
func backlogWindow(readable uint64) uint64 { return readable - readable/16 }

// runSampleTransferLoop transfers the samples of a continuous (audio)
// flow to one mirror's target until ctx is canceled or the target is
// lost. Closes done on exit.
//
// Each transfer carries xferBatch samples, and the loop waits until the
// next batch is due, untilIndex being the time until a sample index is,
// as runContinuous in tools/mxl-fabrics-demo/demo.cpp transfers batches
// of maxSyncBatchSizeHint and sleeps until the next index. interval is
// the time one batch spans, past which a transfer counts as late.
// Once the head has stood for two of them, the producer stopped inside a
// batch, and what it wrote of it is sent as a shorter one: kept back, it
// would be missing at the end of the copy, and read as silence once the
// next producer writes past it. After a mere pause the next batch starts
// where the short one ended.
// Samples are abandoned only once they have left the readable window,
// maxReadable. A skipped range is not a gap the target can see: the
// next transfer commits at its own index, so the target's head moves
// over the range, which libmxl fills with silence.
//
// Nothing is sent until the head moves by a batch: a producer that pauses
// has nothing new, and sending its ring again on every connect would make a
// stalled mirror look alive. The first batch then starts at producerFrom,
// the head the flow's producer started from as far as known, or as far
// back as is safe to read, asked for once the head has moved: connecting
// takes 150 ms and more per target, one target after the other, and what
// the producer wrote meanwhile is still in the ring.
func runSampleTransferLoop(
	ctx context.Context,
	done chan struct{},
	flowID string,
	probeRuntime RuntimeProbe,
	producerFrom func() uint64,
	transferSamples SampleTransferFunc,
	makeProgress, pollProgress ProgressFunc,
	xferBatch uint64,
	maxReadable uint64,
	untilIndex func(index uint64) time.Duration,
	poll, interval time.Duration,
	tracker progressTracker,
) {
	defer close(done)

	l := ctrl.Log.WithName("sample-transfer").WithValues("flowID", flowID)
	if !awaitConnected(ctx, l, makeProgress, pollProgress, tracker) {
		return
	}

	agedOut := maxReadable
	if agedOut > xferBatch {
		agedOut -= xferBatch
	}

	head0, err := probeRuntime()
	if err != nil {
		l.Error(err, "initial Runtime")
		return
	}
	lastSent, moved := head0, false
	// A producer commits blocks, and the head is the end of one. A batch
	// that ends inside a block is not complete when it is due, nor is any
	// after it. Where the loop starts inside a block, first is the size of
	// a short batch after which whole ones end at the head.
	var first uint64
	seen, seenAt := head0, time.Now()
	tracker.recordHead(head0, time.Now())

	rec := tracker.source()

	for ctx.Err() == nil {
		head, err := probeRuntime()
		if err != nil {
			l.Error(err, "Runtime")
			wait(ctx, poll)
			continue
		}
		tracker.recordHead(head, time.Now())
		if !moved && head >= head0+xferBatch {
			moved = true
			latest := head0
			if head0 == 0 { // the ring had no samples yet
				latest = head
			}
			lastSent = min(latest, max(producerFrom(), head-min(head, backlogWindow(agedOut))))
			first = (latest - lastSent) % xferBatch
		}
		if head != seen {
			seen, seenAt = head, time.Now()
		}
		// The head can step back behind what was sent.
		stopped := moved && head > lastSent && time.Since(seenAt) >= 2*interval
		if head < lastSent+xferBatch && !stopped {
			// Capped at one batch: untilIndex reads this node's clock,
			// not the producer's.
			wait(ctx, min(max(untilIndex(lastSent+xferBatch), poll), interval))
			continue
		}

		if agedOut > 0 && head-lastSent > agedOut {
			l.Info("reader fell behind writer, skipping samples",
				"fromIndex", lastSent+1, "toIndex", head)
			tracker.recordAgedOut(time.Now())
			// Whole batches behind the head, so that the next ones end at a
			// block too. A short batch here would free less of the window
			// than the producer writes during a slow transfer.
			back := agedOut
			if back > xferBatch {
				back -= back % xferBatch
			}
			tracker.recordSkipped(head - back - lastSent)
			lastSent, first = head-back, 0
		}

		count := min(xferBatch, head-lastSent)
		if first > 0 {
			count = min(first, count)
		}
		end := lastSent + count
		bytes, err := transferSamples(end, int(count))
		switch {
		case err == nil:
		case retryablePost(err):
			_ = makeProgress()
			wait(ctx, poll)
			continue
		default:
			l.Error(err, "TransferSamples", "class", classifyFabricError(err).String(),
				"headIndex", end, "count", count)
			tracker.recordPostFailed(err)
			tracker.recordDropped(false)
			return
		}
		posted := time.Now()
		late, err := awaitTransfer(ctx, makeProgress, pollProgress, posted, interval)
		// Recorded once the transfer is no longer outstanding; the
		// batch's arrival latency includes the transfer.
		rec.Read(nil, end, count)
		if err != nil {
			if ctx.Err() == nil {
				l.Info("lost the mirror target", "headIndex", end, "error", err.Error())
				if errors.Is(err, errEvicted) {
					tracker.recordTargetEvicted()
				}
				tracker.recordDropped(true)
			}
			return
		}
		tracker.recordCompleted(end, bytes, late, time.Now())
		lastSent, first = end, 0
	}
}
