package mxlfswatch

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

const id2 = "11111111-2222-3333-4444-555555555555"

// unfilledRun runs RunUnfilled over the test domain, with readers telling
// who reads at which time since the start, and returns when each process
// was asked for.
func unfilledRun(t *testing.T, domain string, unfilled []string, readers func(at time.Duration, ids []string) map[string]int32) (asked map[int32][]time.Duration, looked []time.Duration) {
	t.Helper()
	asked = map[int32][]time.Duration{}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		tr := newTrigger(nil, false, domain)
		tr.ProcessStart = func(int32) (string, bool) { return "1", true }
		tr.Dispatcher = materialize(func(pid int32) { asked[pid] = append(asked[pid], time.Since(start)) })
		tr.Readers = func(_ context.Context, ids []string) (map[string]int32, error) {
			looked = append(looked, time.Since(start))
			return readers(time.Since(start), ids), nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		in, done := make(chan string), make(chan struct{})
		go func() { defer close(done); tr.RunUnfilled(ctx, in) }()
		for _, id := range unfilled {
			in <- id
		}
		time.Sleep(10 * time.Second)
		cancel()
		<-done
	})
	return asked, looked
}

type materialize func(pid int32)

func (m materialize) Materialize(_ context.Context, pid int32, _ string) error {
	m(pid)
	return nil
}

// A process that opened the ring while it was a copy never opens it again,
// so once the mirror is gone nothing but this asks for it. One slow to map
// what it opened is found by the second look.
func TestRunUnfilled_AsksForTheReadersLeftOnTheRing(t *testing.T) {
	d := domainWithPlaceholder(t)
	asked, looked := unfilledRun(t, d, []string{id}, func(at time.Duration, _ []string) map[string]int32 {
		if at < 2*time.Second {
			return map[string]int32{id: 77}
		}
		return map[string]int32{id: 78}
	})
	require.Equal(t, map[int32][]time.Duration{77: {1050 * time.Millisecond}, 78: {5050 * time.Millisecond}}, asked)
	require.Equal(t, []time.Duration{1050 * time.Millisecond, 5050 * time.Millisecond}, looked)
}

// A ring a mirror fills again needs no request, and no walk of /proc.
func TestRunUnfilled_LeavesARingFilledAgain(t *testing.T) {
	d := domainWithPlaceholder(t)
	require.NoError(t, os.Remove(mxlv1alpha1.PlaceholderMarker(d, id)))
	asked, looked := unfilledRun(t, d, []string{id}, func(time.Duration, []string) map[string]int32 {
		return map[string]int32{id: 77}
	})
	require.Empty(t, asked)
	require.Empty(t, looked)
}

// A gateway that stops leaves every copy on the node at once; they are
// looked at with few walks of /proc, not one each.
func TestRunUnfilled_LooksAtManyFlowsTogether(t *testing.T) {
	d := domainWithPlaceholder(t)
	require.NoError(t, os.WriteFile(mxlv1alpha1.PlaceholderMarker(d, id2), nil, 0o644))
	var flows []string
	for range 50 {
		flows = append(flows, id, id2)
	}
	_, looked := unfilledRun(t, d, flows, func(time.Duration, []string) map[string]int32 { return nil })
	require.Len(t, looked, 2)
}
