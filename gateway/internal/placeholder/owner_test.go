package placeholder

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/qvest-digital/go-mxl/mxl"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

const producerUID, strangerUID = 1000, 1001

// asUID runs f with the file access of a process of uid that has no
// capabilities over files. The change is this thread's alone.
func asUID(t *testing.T, uid uintptr, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Never unlocked, so the thread ends with the goroutine.
		runtime.LockOSThread()
		_, _, _ = syscall.RawSyscall(syscall.SYS_SETFSUID, uid, 0, 0)
		// It reports no error, only the uid in effect before.
		if now, _, _ := syscall.RawSyscall(syscall.SYS_SETFSUID, uid, 0, 0); now != uid {
			t.Errorf("cannot act as uid %d without CAP_SETUID", uid)
			return
		}
		f()
	}()
	<-done
}

func needsRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("needs root to act as another uid")
	}
}

func ownedOrigin(uid int64) mxlv1alpha1.MxlFlowLocation {
	loc := origin
	loc.OwnerUID = &uid
	return loc
}

// requireOwner checks the owner and modes of a flow directory and of all
// in it.
func requireOwner(t *testing.T, dir string, uid int) {
	t.Helper()
	require.NoError(t, filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		require.NoError(t, err)
		require.Equal(t, uid, int(info.Sys().(*syscall.Stat_t).Uid), path)
		require.Zero(t, info.Mode().Perm()&0o022, "%s is writable by others: %s", path, info.Mode())
		return nil
	}))
}

// openAs opens the test flow for writing as uid.
func openAs(t *testing.T, h *handles, uid uintptr) (inst *mxl.Instance, w *mxl.Writer, created bool, err error) {
	t.Helper()
	asUID(t, uid, func() {
		if inst, err = mxl.NewInstance(h.dir, ""); err == nil {
			w, created, err = inst.NewWriter(flowDef)
		}
	})
	return
}

// A producer that comes to a node where the gateway holds a placeholder
// of its flow opens it, wins it, and leaves nothing of it when it closes.
// No other uid can open or change it, before or after.
func TestOnlyTheOriginsOwnerTakesAPlaceholderOver(t *testing.T) {
	needsRoot(t)
	for name, mode := range map[string]os.FileMode{"plain": 0o777, "sticky": 0o777 | os.ModeSticky} {
		t.Run(name, func(t *testing.T) {
			h := newDomain(t)
			require.NoError(t, os.Chmod(h.dir, mode))
			m := newManager(t, h, flow(ownedOrigin(producerUID)))
			reconcileFlow(t, m)
			require.Equal(t, []string{flowID}, m.Held())
			requireOwner(t, flowDir(h), producerUID)

			stranger := func() {
				inst, _, _, err := openAs(t, h, strangerUID)
				require.Error(t, err, "a stranger opened the copy for writing")
				_ = inst.Close()
				asUID(t, strangerUID, func() {
					err = os.Remove(filepath.Join(flowDir(h), "flow_def.json"))
				})
				require.ErrorIs(t, err, os.ErrPermission)
			}
			stranger()
			inst, w, created, err := openAs(t, h, producerUID)
			require.NoError(t, err, "the producer was refused")
			require.False(t, created)

			// The producer is a thread of this process here, so its lock
			// does not count as foreign.
			saved := foreignWriters
			foreignWriters = func(string) (int, error) { return 1, nil }
			t.Cleanup(func() { foreignWriters = saved })
			m.CheckLocalWriters(logr.Discard())
			require.Empty(t, m.Held())
			requireOwner(t, flowDir(h), producerUID)
			stranger()

			asUID(t, producerUID, func() { _ = w.Close(); _ = inst.Close() })
			require.NoDirExists(t, flowDir(h))
		})
	}
}

// Without a published uid the copy stays closed to every other uid, and
// is given once the uid is known.
func TestPlaceholderIsGivenOnceTheOwnerIsKnown(t *testing.T) {
	needsRoot(t)
	h := newDomain(t)
	f := flow(origin)
	m := newManager(t, h, f)
	reconcileFlow(t, m)
	requireOwner(t, flowDir(h), 0)

	require.NoError(t, m.Client.Get(context.Background(), types.NamespacedName{Name: flowID}, f))
	f.Status.Locations = []mxlv1alpha1.MxlFlowLocation{ownedOrigin(producerUID)}
	require.NoError(t, m.Client.Status().Update(context.Background(), f))
	reconcileFlow(t, m)
	requireOwner(t, flowDir(h), producerUID)
}

// The gateway can still hold again and remove what it gave away. The test
// shows that only without CAP_DAC_OVERRIDE, as the gateway runs.
func TestGivenPlaceholderIsHeldAgainAndRemoved(t *testing.T) {
	needsRoot(t)
	h := newDomain(t)
	f := flow(ownedOrigin(producerUID))
	m := newManager(t, h, f)
	reconcileFlow(t, m)
	m.leaveAll(logr.Discard())
	requireOwner(t, flowDir(h), producerUID)

	m = newManager(t, h, f)
	reconcileFlow(t, m)
	require.Equal(t, []string{flowID}, m.Held())
	requireOwner(t, flowDir(h), producerUID)

	require.NoError(t, m.Client.Delete(context.Background(), f))
	reconcileFlow(t, m)
	require.NoDirExists(t, flowDir(h))
}

// A flow a sibling writer keeps goes back to its owner when one closes.
func TestCloseKeepsTheOwnerOfAFlowStillWritten(t *testing.T) {
	needsRoot(t)
	h := newDomain(t)
	one, _, err := h.inst.NewWriter(flowDef)
	require.NoError(t, err)
	two, _, err := h.inst.NewWriter(flowDef)
	require.NoError(t, err)
	require.NoError(t, GiveTo(h.dir, flowID, producerUID))
	require.NoError(t, Close(one, h.dir, flowID))
	requireOwner(t, flowDir(h), producerUID)
	require.NoError(t, Close(two, h.dir, flowID))
	require.NoDirExists(t, flowDir(h))
}

// The owner of a copy can put anything into it. Taking it back changes
// nothing outside it and leaves nothing the gateway would block on.
func TestTakeBackStaysInItsOwnFlow(t *testing.T) {
	needsRoot(t)
	d := t.TempDir()
	owner := func(p string) int {
		i, err := os.Lstat(p)
		require.NoError(t, err)
		return int(i.Sys().(*syscall.Stat_t).Uid)
	}
	outside := filepath.Join(d, "outside")
	linked := filepath.Join(d, "linked")
	dir := filepath.Join(d, "f.mxl-flow")
	require.NoError(t, os.Mkdir(dir, 0o777))
	t.Cleanup(func() { _ = os.Chown(dir, 0, -1) })
	for _, p := range []string{outside, linked, filepath.Join(dir, "data")} {
		require.NoError(t, os.WriteFile(p, nil, 0o644))
	}
	// Before the file is another uid's: the kernel may refuse it then.
	require.NoError(t, os.Link(linked, filepath.Join(dir, "channels")))
	for _, p := range []string{outside, linked, filepath.Join(dir, "data")} {
		require.NoError(t, os.Chown(p, producerUID, -1))
	}
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "access")))
	require.NoError(t, syscall.Mkfifo(filepath.Join(dir, "flow_def.json"), 0o644))
	require.NoError(t, os.Chown(dir, producerUID, -1))

	was, err := TakeBack(d, "f", producerUID)
	require.NoError(t, err)
	require.Equal(t, producerUID, was)
	requireOwner(t, dir, 0)
	left, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, left, 1)
	require.Equal(t, "data", left[0].Name())
	require.Equal(t, producerUID, owner(outside))
	require.Equal(t, producerUID, owner(linked))

	// Another producer's flow behind a symlink, and one that is written.
	require.NoError(t, GiveTo(d, "f", producerUID))
	require.NoError(t, os.Symlink(dir, filepath.Join(d, "link.mxl-flow")))
	_, err = TakeBack(d, "link", producerUID)
	require.Error(t, err)
	require.Error(t, GiveTo(d, "link", strangerUID))
	saved := foreignWriters
	foreignWriters = func(string) (int, error) { return 1, nil }
	t.Cleanup(func() { foreignWriters = saved })
	_, err = TakeBack(d, "f", producerUID)
	require.ErrorIs(t, err, errLocalWriter)
	require.Equal(t, producerUID, owner(dir))
	require.NoError(t, GiveTo(d, "f", strangerUID))
	require.Equal(t, producerUID, owner(dir), "gave away a flow that is not the gateway's")
}

// A directory of another uid is replaced, as that uid may still write
// into files it opened, and so is a copy whose flow changed its owner.
// Neither what is in it nor its names stop the gateway.
func TestCopyOfAnotherUIDIsReplaced(t *testing.T) {
	needsRoot(t)
	h := newDomain(t)
	require.NoError(t, os.Chmod(h.dir, 0o777))
	inst, w, _, err := openAs(t, h, strangerUID)
	require.NoError(t, err)
	require.NoError(t, w.Detach())
	t.Cleanup(func() { _ = inst.Close() })
	var held *os.File
	asUID(t, strangerUID, func() {
		held, err = os.OpenFile(filepath.Join(flowDir(h), "data"), os.O_RDWR, 0)
		require.NoError(t, err)
		require.NoError(t, os.Mkdir(filepath.Join(flowDir(h), "\xff"), 0o755))
	})
	defer func() { _ = held.Close() }()

	f := flow(ownedOrigin(producerUID))
	m := newManager(t, h, f)
	inode := func() uint64 {
		i, err := os.Stat(filepath.Join(flowDir(h), "data"))
		require.NoError(t, err)
		return i.Sys().(*syscall.Stat_t).Ino
	}
	old := inode()
	reconcileFlow(t, m)
	require.Equal(t, []string{flowID}, m.Held())
	require.NotEqual(t, old, inode())
	requireOwner(t, flowDir(h), producerUID)

	old = inode()
	require.NoError(t, m.Client.Get(context.Background(), types.NamespacedName{Name: flowID}, f))
	f.Status.Locations = []mxlv1alpha1.MxlFlowLocation{ownedOrigin(strangerUID)}
	require.NoError(t, m.Client.Status().Update(context.Background(), f))
	reconcileFlow(t, m)
	require.NotEqual(t, old, inode())
	requireOwner(t, flowDir(h), strangerUID)

	// The owner of a held placeholder swaps its definition for a FIFO.
	def := filepath.Join(flowDir(h), "flow_def.json")
	asUID(t, strangerUID, func() {
		require.NoError(t, os.Remove(def))
		require.NoError(t, syscall.Mkfifo(def, 0o644))
	})
	reconcileFlow(t, m)
	require.Equal(t, []string{flowID}, m.Held())
	_, err = ReadDefinition(flowDir(h))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		left, err := filepath.Glob(filepath.Join(h.dir, asidePrefix+"*"))
		return err == nil && len(left) == 0
	}, 5*time.Second, 10*time.Millisecond, "a replaced copy stayed")
}

// Whatever a tenant puts at a flow's name, held or not, the gateway
// neither waits for it nor follows it nor gives the flow up.
func TestAnythingAtTheFlowsNameIsReplaced(t *testing.T) {
	needsRoot(t)
	for name, plant := range map[string]func(path, other string) error{
		"fifo":    func(path, _ string) error { return syscall.Mkfifo(path, 0o666) },
		"symlink": func(path, other string) error { return os.Symlink(other, path) },
		"closed":  func(path, _ string) error { return os.Mkdir(path, 0o700) },
		"deep": func(path, _ string) error {
			return os.MkdirAll(filepath.Join(path, strings.Repeat("d/", 200)), 0o700)
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newDomain(t)
			require.NoError(t, os.Chmod(h.dir, 0o777|os.ModeSticky))
			other := filepath.Join(h.dir, "other")
			require.NoError(t, os.Mkdir(other, 0o755))
			m := newManager(t, h, flow(ownedOrigin(producerUID)))
			put := func(uid uintptr) {
				var err error
				asUID(t, uid, func() { err = plant(flowDir(h), other) })
				require.NoError(t, err)
			}
			put(strangerUID)
			reconcileFlow(t, m)
			require.Equal(t, []string{flowID}, m.Held())
			requireOwner(t, flowDir(h), producerUID)

			// The owner may rename its copy away.
			var err error
			asUID(t, producerUID, func() { err = os.Rename(flowDir(h), filepath.Join(h.dir, "away")) })
			require.NoError(t, err)
			put(strangerUID)
			reconcileFlow(t, m)
			require.Equal(t, []string{flowID}, m.Held())
			requireOwner(t, flowDir(h), producerUID)
			requireOwner(t, other, 0)
		})
	}
}

// Only a directory of a known other owner is replaced: before a uid is
// published, one of another uid may be a copy given away earlier, which
// readers have open. A producer's that is written is left to it.
func TestCopyIsKeptWhileItsOwnerIsUnknown(t *testing.T) {
	needsRoot(t)
	h := newDomain(t)
	m := newManager(t, h, flow(ownedOrigin(producerUID)))
	reconcileFlow(t, m)
	m.leaveAll(logr.Discard())
	before, err := os.Stat(filepath.Join(flowDir(h), "data"))
	require.NoError(t, err)

	m = newManager(t, h, flow(origin))
	reconcileFlow(t, m)
	after, err := os.Stat(filepath.Join(flowDir(h), "data"))
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.NoError(t, GiveTo(h.dir, flowID, producerUID))
	reconcileFlow(t, m)
	require.Equal(t, []string{flowID}, m.Held())

	saved := foreignWriters
	foreignWriters = func(string) (int, error) { return 1, nil }
	t.Cleanup(func() { foreignWriters = saved })
	_, err = Foreign(h.dir, flowID, strangerUID)
	require.ErrorIs(t, err, errLocalWriter)
}

// A take-back that fails changes nothing, so the next one checks again.
func TestFailedTakeBackLeavesTheOwner(t *testing.T) {
	needsRoot(t)
	d := t.TempDir()
	dir := filepath.Join(d, "f.mxl-flow")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, strings.Repeat("d/", maxDepth+2)), 0o755))
	require.NoError(t, os.Chown(dir, producerUID, -1))
	for range 2 {
		_, err := TakeBack(d, "f", producerUID)
		require.Error(t, err)
	}
	require.NoError(t, RemoveTree(dir))
	require.NoDirExists(t, dir)
}

func TestOwnerOf(t *testing.T) {
	a, b := ownedOrigin(7), ownedOrigin(8)
	b.NodeName = "node-c"
	f := flow(a, b)
	f.Status.OriginNode = "node-c"
	require.Equal(t, 8, OwnerOf(f))
	f.Status.Locations[1].OwnerUID = nil
	require.Equal(t, os.Geteuid(), OwnerOf(f), "took the uid of another Origin")
	require.Equal(t, os.Geteuid(), OwnerOf(flow(origin)))
	ready := ownedOrigin(9)
	ready.Phase = mxlv1alpha1.MxlFlowLocationReady
	require.Equal(t, os.Geteuid(), OwnerOf(flow(ready)))
}
