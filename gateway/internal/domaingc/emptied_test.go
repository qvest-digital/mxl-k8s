package domaingc

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
)

// Only what libmxl left of a flow goes: a flow with content is a
// producer's or a copy, and an empty directory of another name is no flow.
func TestRemoveEmptiedTakesOnlyEmptyFlowDirectories(t *testing.T) {
	d := t.TempDir()
	for _, p := range []string{"emptied.mxl-flow", "live.mxl-flow/grains", ".mxl-tmp-building"} {
		require.NoError(t, os.MkdirAll(filepath.Join(d, p), 0o755))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { (&Sweeper{DomainPath: d, Log: logr.Discard()}).RemoveEmptied(ctx); close(done) }()

	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(d, "emptied.mxl-flow"))
		return os.IsNotExist(err)
	}, 10*time.Second, 20*time.Millisecond)
	cancel()
	<-done
	require.DirExists(t, filepath.Join(d, "live.mxl-flow", "grains"))
	require.DirExists(t, filepath.Join(d, ".mxl-tmp-building"))
}
