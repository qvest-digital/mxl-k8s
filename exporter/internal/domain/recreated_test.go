package domain

import (
	"testing"
	"time"

	"github.com/qvest-digital/go-mxl/mxl"
	"github.com/stretchr/testify/require"
)

// writeGrainAt commits one complete grain at idx.
func writeGrainAt(t *testing.T, w *mxl.Writer, idx uint64) {
	t.Helper()
	ga, err := w.OpenGrain(idx)
	require.NoError(t, err)
	require.NoError(t, ga.Commit(ga.TotalSlices, 0))
}

func TestScanFollowsAFlowCreatedAgainBetweenTwoScans(t *testing.T) {
	// A Deployment replaces a deleted pod at once, so a writer that
	// releases its flow on SIGTERM and its replacement, which creates
	// the flow again under the same id, can both act between two scans.
	// The domain then lists the flow at every scan, while the reader
	// opened on the first data file keeps mapping it after the release
	// deleted it. Without reopening, the head is frozen at the old
	// writer's last grain for as long as the flow lives, although the
	// new writer commits every grain.
	dir := t.TempDir()
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })

	old, created, err := inst.NewWriter(activeTestFlowDef)
	require.NoError(t, err)
	require.True(t, created)
	rate := old.Config().Common.GrainRate
	first := mxl.CurrentIndex(rate)
	writeGrainAt(t, old, first)

	d, err := Open(dir, time.Minute)
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	require.NoError(t, d.Scan())
	obs := d.Observe()
	require.Len(t, obs, 1)
	require.True(t, obs[0].HaveInfo)
	require.Equal(t, first, obs[0].Info.Runtime.HeadIndex)
	before := obs[0].Inode
	require.NotZero(t, before)

	// The last writer's release deletes the flow, and a new writer
	// creates it again; no scan runs in between.
	require.NoError(t, old.Close())
	renewed, created, err := inst.NewWriter(activeTestFlowDef)
	require.NoError(t, err)
	t.Cleanup(func() { _ = renewed.Close() })
	require.True(t, created, "the release must have deleted the flow, or this is not a new flow")
	next := first + 100
	writeGrainAt(t, renewed, next)

	require.NoError(t, d.Scan())
	obs = d.Observe()
	require.Len(t, obs, 1)
	require.True(t, obs[0].Present)
	require.True(t, obs[0].HaveInfo)
	require.Equal(t, next, obs[0].Info.Runtime.HeadIndex,
		"the head must be the new writer's, not the deleted flow's last one")
	require.NotZero(t, obs[0].Inode)
	require.NotEqual(t, before, obs[0].Inode,
		"a flow created again has a new data file, which is how a reader of the series tells it was removed")
}

func TestScanKeepsTheReaderOfAFlowThatStays(t *testing.T) {
	// A second writer that opens the flow while the first holds it
	// writes the same data file, so the reader is not reopened and the
	// head follows both.
	dir := t.TempDir()
	inst, err := mxl.NewInstance(dir, "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = inst.Close() })

	w, _, err := inst.NewWriter(activeTestFlowDef)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	first := mxl.CurrentIndex(w.Config().Common.GrainRate)
	writeGrainAt(t, w, first)

	d, err := Open(dir, time.Minute)
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	require.NoError(t, d.Scan())
	d.mu.Lock()
	reader, ino := d.flows[activeTestFlowID].reader, d.flows[activeTestFlowID].ino
	d.mu.Unlock()
	require.NotNil(t, reader)
	require.NotZero(t, ino)

	writeGrainAt(t, w, first+1)
	require.NoError(t, d.Scan())
	d.mu.Lock()
	same := d.flows[activeTestFlowID].reader == reader
	d.mu.Unlock()
	require.True(t, same, "a flow whose data file did not change keeps its reader")
	obs := d.Observe()
	require.Equal(t, first+1, obs[0].Info.Runtime.HeadIndex)
	require.Equal(t, ino, obs[0].Inode, "a flow that stays keeps its data file")
}
