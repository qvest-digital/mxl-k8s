package placeholder

import (
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/go-logr/logr"
	"github.com/qvest-digital/go-mxl/mxl"
	"github.com/stretchr/testify/require"
)

// asOtherUID runs f with the file access of a process of another uid that
// has no capabilities over files. The change is this thread's alone.
func asOtherUID(t *testing.T, f func()) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("needs root to act as another uid")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Never unlocked, so the thread ends with the goroutine.
		runtime.LockOSThread()
		_, _, _ = syscall.RawSyscall(syscall.SYS_SETFSUID, 1000, 0, 0)
		f()
	}()
	<-done
}

// A producer of another uid that comes to a node where the gateway holds
// a placeholder of its flow opens it, wins it, and leaves nothing of it
// when it closes. In a sticky domain the empty directory stays, which
// domaingc removes.
func TestLocalWriterOfAnotherUIDWins(t *testing.T) {
	for name, mode := range map[string]os.FileMode{"plain": 0o777, "sticky": 0o777 | os.ModeSticky} {
		t.Run(name, func(t *testing.T) {
			h := newDomain(t)
			require.NoError(t, os.Chmod(h.dir, mode))
			m := newManager(t, h, flow(origin))
			reconcileFlow(t, m)
			require.Equal(t, []string{flowID}, m.Held())

			var inst *mxl.Instance
			var w *mxl.Writer
			var created bool
			var err error
			asOtherUID(t, func() {
				if inst, err = mxl.NewInstance(h.dir, ""); err == nil {
					w, created, err = inst.NewWriter(flowDef)
				}
			})
			require.NoError(t, err, "a producer of another uid was refused")
			require.False(t, created)

			// The producer is a thread of this process here, so its lock
			// does not count as foreign.
			saved := foreignWriters
			foreignWriters = func(string) (int, error) { return 1, nil }
			t.Cleanup(func() { foreignWriters = saved })
			m.CheckLocalWriters(logr.Discard())
			require.Empty(t, m.Held())

			asOtherUID(t, func() { _ = w.Close(); _ = inst.Close() })
			left, err := os.ReadDir(flowDir(h))
			if name == "plain" {
				require.ErrorIs(t, err, os.ErrNotExist)
				return
			}
			require.NoError(t, err)
			require.Empty(t, left, "the producer left content of its flow")
		})
	}
}

// What a flow directory's name leads to is only changed inside it, and
// another uid's flow not at all.
func TestShareFlowStaysInItsOwnFlow(t *testing.T) {
	d := t.TempDir()
	outside := filepath.Join(d, "outside")
	require.NoError(t, os.WriteFile(outside, nil, 0o600))
	dir := filepath.Join(d, "f.mxl-flow")
	require.NoError(t, os.Mkdir(dir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "data"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "flow_def.json"), nil, 0o644))
	require.NoError(t, os.Symlink(outside, filepath.Join(dir, "access")))
	mode := func(p string) os.FileMode {
		i, err := os.Stat(p)
		require.NoError(t, err)
		return i.Mode().Perm()
	}

	require.NoError(t, ShareFlow(d, "f"))
	require.Equal(t, os.FileMode(0o777), mode(dir))
	require.Equal(t, os.FileMode(0o666), mode(filepath.Join(dir, "data")))
	require.Equal(t, os.FileMode(0o644), mode(filepath.Join(dir, "flow_def.json")))
	require.Equal(t, os.FileMode(0o600), mode(outside))

	other := filepath.Join(d, "other.mxl-flow")
	require.NoError(t, os.Mkdir(other, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(other, "data"), nil, 0o644))
	require.NoError(t, os.Symlink(other, filepath.Join(d, "link.mxl-flow")))
	require.Error(t, ShareFlow(d, "link"))
	require.Equal(t, os.FileMode(0o755), mode(other))
	require.Equal(t, os.FileMode(0o644), mode(filepath.Join(other, "data")))

	if os.Geteuid() != 0 {
		return
	}
	require.NoError(t, os.Chmod(dir, 0o755))
	require.NoError(t, os.Chown(dir, 1000, 1000))
	require.NoError(t, ShareFlow(d, "f"))
	require.Equal(t, os.FileMode(0o755), mode(dir))
}
