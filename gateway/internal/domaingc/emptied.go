package domaingc

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// emptiedInterval is how often emptied flow directories are looked for. A
// producer that starts again meanwhile fails to open its flow.
const emptiedInterval = time.Second

// RemoveEmptied removes the flow directories without content until ctx
// ends, whatever Interval is.
//
// libmxl removes a flow when its last writer closes. In a domain with the
// sticky bit, a producer that took over a flow the gateway created can
// remove the content but not the directory, which is the gateway's. libmxl
// takes the empty directory for an existing flow and fails to open it, so
// no producer could write that flow here again. A flow is published by
// renaming a complete directory into place, so an empty one is never one
// that is being created.
func (s *Sweeper) RemoveEmptied(ctx context.Context) {
	t := time.NewTicker(emptiedInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.removeEmptied()
		}
	}
}

func (s *Sweeper) removeEmptied() {
	entries, err := os.ReadDir(s.DomainPath)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasSuffix(e.Name(), flowDirSuffix) {
			continue
		}
		// rmdir takes only an empty directory, so there is no check of the
		// content that a producer could overtake.
		if syscall.Rmdir(filepath.Join(s.DomainPath, e.Name())) == nil {
			s.Log.Info("removed an emptied flow directory", "directory", e.Name())
		}
	}
}
