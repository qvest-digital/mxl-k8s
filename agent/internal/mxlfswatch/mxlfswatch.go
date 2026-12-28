// Package mxlfswatch starts mirrors for placeholders on an mxlfs domain.
//
// On an mxlfs domain the gateway lists every flow through a placeholder,
// so a consumer opens a flow it has no copy of without failing. What
// tells the agent the flow is wanted is the consumer opening the
// placeholder's ring: libmxl maps every grain file, or the channels file,
// when it opens a flow, and directory scans never do. A path walk that
// finds no flow at all, not even a placeholder, waits in the kernel when
// the domain is mounted with wait=, and is reported through
// MXLFS_IOC_WANTED_NEXT.
package mxlfswatch

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/qvest-digital/mxl-k8s/agent/internal/fanotify"
	"github.com/qvest-digital/mxl-k8s/agent/internal/intent"
	"github.com/qvest-digital/mxl-k8s/agent/internal/keyed"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// Magic is the f_type statfs reports for an mxlfs.
const Magic = 0x6d786c66

// IsMxlfs reports whether path is on an mxlfs.
func IsMxlfs(path string) bool {
	var st unix.Statfs_t
	return unix.Statfs(path, &st) == nil && st.Type == Magic
}

// ringFile matches what libmxl maps when it opens a flow: a grain of a
// discrete flow or the channels of a continuous one.
var ringFile = regexp.MustCompile(`/([0-9a-fA-F-]{36})\.mxl-flow/(grains/data\.[0-9]+|channels)$`)

// Materializer is the part of the intent dispatcher a trigger needs.
type Materializer interface {
	Materialize(ctx context.Context, pid int32, path string) error
}

// Trigger turns opens of placeholder rings into mirror requests.
type Trigger struct {
	Dispatcher Materializer
	// Ours reports whether pid belongs to mxl-k8s itself: the gateway
	// creating and filling placeholders, the exporter reading them.
	Ours func(ctx context.Context, pid int32) bool
	// CopyOpened is called for every open of a ring that is no
	// placeholder, by mxl-k8s itself included: telling whose open it is
	// can wait on the API server, and the opens of placeholders queue
	// behind it. It must not block. Nil is not called.
	CopyOpened func()
	// Readers returns, of the flows ids, those whose mirror is gone and
	// that pods still read, with a process reading each; see RunUnfilled.
	Readers func(ctx context.Context, ids []string) (map[string]int32, error)
	// Window is how long one process's open of one flow counts as one
	// request; libmxl opens every grain file of a flow in a burst.
	Window time.Duration
	Log    logr.Logger
	// Domain is the domain directory, as this process sees it, of the
	// filesystem the opens are on. An open's path is the opener's: a pod
	// that mounts the domain at /mxl opens /mxl/<id>.mxl-flow/..., so the
	// flow is found by its name below Domain, not by the path's prefix.
	Domain string

	// ProcessStart identifies a process's lifetime: its start time, read
	// as the kernel reports it, or false once it is gone. Nil reads
	// /proc, which the agent sees with the host's pids.
	ProcessStart func(pid int32) (string, bool)

	mu       sync.Mutex
	seen     map[string]time.Time
	asking   map[string]bool // the (pid, flow) requests still being made
	requests sync.WaitGroup  // the mirror requests Handle started
}

// minRetry is the shortest wait before a refused request is made again;
// tests shorten it.
var minRetry = time.Second

// maxRetry is the longest a refused request backs off to, before the wait is
// spread.
const maxRetry = 15 * time.Second

// retryable is a refusal that could pass later, as the intent
// dispatcher reports for its burst limit, for a mirror name a terminating
// mirror still holds, for a gateway that does not report multiDomain, for
// an API call that failed and for an origin whose Lease expired.
// A zero RetryAfter is a refusal that waiting does not lift, and is final.
type retryable interface{ RetryAfter() time.Duration }

// processStart reads the start time of pid, field 22 of /proc/<pid>/stat,
// which tells a process apart from a later one under the same pid.
func processStart(pid int32) (string, bool) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", false
	}
	// The command name in field 2 may hold spaces; the fields after it
	// start past its closing parenthesis.
	i := strings.LastIndexByte(string(raw), ')')
	if i < 0 {
		return "", false
	}
	f := strings.Fields(string(raw[i+1:]))
	if len(f) < 20 {
		return "", false
	}
	return f[19], true
}

// request asks for a mirror of the placeholder a process opened. The
// open has already succeeded, so a refused request reaches no one: the
// process maps a ring nothing fills and does not open it again. A request
// refused by the burst limit, a terminating mirror, a gateway that does
// not report multiDomain, a failed API call or an expired origin Lease is
// made again when the refusal says it could pass, for as long as the
// process lives and the flow is still a placeholder here. Any other error, such as a flow no
// MxlFlow names, ends a first request, but not one already waiting. A
// refusal waiting cannot lift, as by a count of live mirrors, is final,
// and a mirror that exists is the gateway's to fill. Each request costs
// API calls on the agent's intent client, so all but the burst limit's
// retries, which it paces itself, are backed off up to maxRetry and spread
// at random over as long again.
func (t *Trigger) request(ctx context.Context, pid int32, domain, id string) {
	start := t.ProcessStart
	if start == nil {
		start = processStart
	}
	born, _ := start(pid)
	path := filepath.Join(domain, id+".mxl-flow", "data")
	backoff := minRetry
	for retries := 0; ; retries++ {
		err := t.Dispatcher.Materialize(ctx, pid, path)
		if err == nil {
			if retries > 0 {
				t.Log.Info("placeholder read, mirror requested again and granted", "flowID", id, "pid", pid)
			}
			return
		}
		var r retryable
		says := errors.As(err, &r)
		if says && r.RetryAfter() <= 0 || !says && retries == 0 || errors.Is(err, intent.ErrMirrorNotReady) {
			t.Log.Info("placeholder read, no mirror", "flowID", id, "pid", pid, "reason", err.Error())
			return
		}
		wait := backoff
		if says {
			wait = max(r.RetryAfter(), minRetry)
		}
		var limit *intent.LimitError
		if !errors.As(err, &limit) {
			wait = max(wait, backoff)
			// Requests refused together would ask together again.
			wait += rand.N(wait)
			backoff = min(2*backoff, maxRetry)
		}
		if retries == 0 {
			t.Log.Info("placeholder read, no mirror yet; asking again while the process runs",
				"flowID", id, "pid", pid, "reason", err.Error(), "after", wait)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if now, ok := start(pid); !ok || now != born || !mxlv1alpha1.IsPlaceholder(domain, id) {
			return
		}
	}
}

// Handle starts a mirror for an open of a placeholder's ring, once per
// process and flow per Window, and reports whether it did. It does not
// wait for the mirror; the OpenWatch running the trigger does, before Run
// returns. An open of any other ring goes to CopyOpened.
func (t *Trigger) Handle(ctx context.Context, o fanotify.Open) bool {
	m := ringFile.FindStringSubmatch(o.Path)
	if m == nil || o.PID <= 0 {
		return false
	}
	domain, id := t.Domain, strings.ToLower(m[1])
	if !mxlv1alpha1.IsPlaceholder(domain, id) {
		if t.CopyOpened != nil {
			t.CopyOpened()
		}
		return false
	}
	key := fmt.Sprintf("%d/%s/%s", o.PID, domain, id)
	window := t.Window
	if window <= 0 {
		window = 10 * time.Second
	}
	now := time.Now()
	t.mu.Lock()
	if t.seen == nil {
		t.seen = make(map[string]time.Time)
	}
	if last, ok := t.seen[key]; ok && now.Sub(last) < window {
		t.mu.Unlock()
		return false
	}
	t.seen[key] = now
	for k, at := range t.seen {
		if now.Sub(at) >= window {
			delete(t.seen, k)
		}
	}
	t.mu.Unlock()
	if t.Ours != nil && t.Ours(ctx, o.PID) {
		return false
	}
	return t.ask(ctx, &t.requests, o.PID, id)
}

// ask starts the request for a mirror of flow id for process pid, in wg,
// and reports whether it did.
func (t *Trigger) ask(ctx context.Context, wg *sync.WaitGroup, pid int32, id string) bool {
	domain := t.Domain
	key := fmt.Sprintf("%d/%s/%s", pid, domain, id)
	// One request per process and flow: an open again after the window,
	// while an earlier request is still waiting to ask again, starts none.
	t.mu.Lock()
	if t.asking[key] {
		t.mu.Unlock()
		return false
	}
	if t.asking == nil {
		t.asking = make(map[string]bool)
	}
	t.asking[key] = true
	t.mu.Unlock()
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			t.mu.Lock()
			delete(t.asking, key)
			t.mu.Unlock()
		}()
		t.request(ctx, pid, domain, id)
	}()
	return true
}

// unfilledAfter is when the readers of a ring whose mirror went are looked
// for: once the gateways have let go of the mirror's name and a reader
// that opened the ring last has mapped it, and again for one slower to.
var unfilledAfter = []time.Duration{time.Second, 5 * time.Second}

// readersTimeout bounds one look for readers, which the next waits for.
const readersTimeout = 10 * time.Second

// RunUnfilled asks for a mirror again for the processes that still read a
// flow of unfilled, the flows whose copy became a placeholder, until ctx
// ends. The gateway keeps the ring, so such a process goes on reading once
// a mirror fills it again; it opened the ring while it was a copy and does
// not open it again, so no open asks for it.
func (t *Trigger) RunUnfilled(ctx context.Context, unfilled <-chan string) {
	var wg sync.WaitGroup
	defer wg.Wait()
	due := make(chan string)
	for {
		select {
		case <-ctx.Done():
			return
		case id := <-unfilled:
			for _, after := range unfilledAfter {
				time.AfterFunc(after, func() {
					select {
					case due <- id:
					case <-ctx.Done():
					}
				})
			}
		case id := <-due:
			// Mirrors that went together are looked at together.
			ids := []string{id}
			for together := time.After(50 * time.Millisecond); together != nil; {
				select {
				case id := <-due:
					ids = append(ids, id)
				case <-together:
					together = nil
				}
			}
			t.askUnfilled(ctx, &wg, ids)
		}
	}
}

// askUnfilled asks for the flows of ids that are placeholders and read.
func (t *Trigger) askUnfilled(ctx context.Context, wg *sync.WaitGroup, ids []string) {
	ids = slices.DeleteFunc(ids, func(id string) bool { return !mxlv1alpha1.IsPlaceholder(t.Domain, id) })
	if len(ids) == 0 {
		return
	}
	lctx, cancel := context.WithTimeout(ctx, readersTimeout)
	defer cancel()
	readers, err := t.Readers(lctx, ids)
	if err != nil {
		t.Log.Error(err, "look for readers of flows whose mirror is gone")
		return
	}
	for id, pid := range readers {
		if t.ask(ctx, wg, pid, id) {
			t.Log.Info("mirror gone under a reader, asking for it again", "flowID", id, "pid", pid)
		}
	}
}

// OpenWatch feeds a Trigger the opens on one filesystem.
type OpenWatch struct {
	t *Trigger
	// run forwards opens until ctx ends, then closes out; close releases
	// the watch. Seams for tests, which cannot mark a filesystem.
	run   func(ctx context.Context, out chan<- fanotify.Open) error
	close func() error
}

// Watch marks the filesystem holding domain for opens and makes domain
// t.Domain. domain is the root of that filesystem, as an mxlfs domain
// is. Opens are handled once Run runs.
func (t *Trigger) Watch(domain string) (*OpenWatch, error) {
	w, err := fanotify.NewOpenWatcher(domain)
	if err != nil {
		return nil, err
	}
	t.Domain = domain
	return &OpenWatch{t: t, run: w.Run, close: w.Close}, nil
}

// Run feeds every open on the watched filesystem to Handle until ctx
// ends, waits for the mirror requests Handle started, and releases the
// watch.
func (o *OpenWatch) Run(ctx context.Context) error {
	defer o.close()
	opens := make(chan fanotify.Open, 256)
	errc := make(chan error, 1)
	go func() { errc <- o.run(ctx, opens) }()
	for op := range opens {
		o.t.Handle(ctx, op)
	}
	o.t.requests.Wait()
	return <-errc
}

// Close releases a watch Run never ran.
func (o *OpenWatch) Close() error { return o.close() }

// wantedReq mirrors struct mxlfs_wanted_req in mxlfs_uapi.h. Flags
// is 0: mxlfs 0.1.0-rc.9 and later fail any bit with EINVAL, and an
// older module reads those bytes as the end of Path, which it only
// writes.
type wantedReq struct {
	ID        uint64
	PID       uint32
	TimeoutMs uint32
	Path      [4076]byte
	Flags     uint32
}

// iocWantedNext is _IOWR('x', 5, struct mxlfs_wanted_req).
const iocWantedNext = 3<<30 | uintptr(unsafe.Sizeof(wantedReq{}))<<16 | 'x'<<8 | 5

// Mount is where this process sees the root of a filesystem.
type Mount struct {
	Root       string // the mount's root within its filesystem
	MountPoint string
}

// MountOf returns the mount of the mxlfs holding path, from
// /proc/self/mountinfo: the deepest mount point that is a prefix of path.
func MountOf(path string) (Mount, error) {
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return Mount{}, err
	}
	defer f.Close()
	var best Mount
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		sep := -1
		for i, fl := range fields {
			if fl == "-" {
				sep = i
				break
			}
		}
		if sep < 0 || len(fields) < sep+2 || fields[sep+1] != "mxlfs" || len(fields) < 5 {
			continue
		}
		mp := unescape(fields[4])
		if (path == mp || strings.HasPrefix(path, strings.TrimSuffix(mp, "/")+"/")) && len(mp) > len(best.MountPoint) {
			best = Mount{Root: unescape(fields[3]), MountPoint: mp}
		}
	}
	if best.MountPoint == "" {
		return Mount{}, fmt.Errorf("no mxlfs mount holds %s", path)
	}
	return best, sc.Err()
}

// unescape undoes mountinfo's octal escapes of space, tab, newline and
// backslash.
func unescape(s string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(s)
}

// Local maps a path from the root of the filesystem to where this process
// sees it, or reports false when the mount does not show it.
func (m Mount) Local(fsPath string) (string, bool) {
	root := strings.TrimSuffix(m.Root, "/")
	if fsPath != root && !strings.HasPrefix(fsPath, root+"/") {
		return "", false
	}
	return filepath.Join(m.MountPoint, strings.TrimPrefix(fsPath, root)), true
}

// Wanted is the queue of flows path walks on an mxlfs wait for.
type Wanted struct {
	mount Mount
	f     *os.File
	// next is wantedNext(f); a seam for tests, which have no mxlfs.
	next  func(req *wantedReq) error
	first *wantedReq // taken by the probe, handed to Run
	// now reads the clock; nil is time.Now. A seam for tests.
	now func() time.Time
}

// wantedHandlers bounds how many flows' wants are handled at once. Each
// handler makes API calls on the agent's intent client.
const wantedHandlers = 8

// unknownFor is how long a flow Materialize answered is not known
// cluster-wide is not looked up again. Every path walk waiting on a
// missing name queues a want, so readers walking into a flow nobody
// publishes cost a round of API lookups per walk; inside the window they
// cost one. It is under the default materialize timeout. It holds back no
// mirror: a flow that becomes known with an Origin gets a placeholder,
// which ends the walks waiting on it, and opening that placeholder asks
// for the mirror through the open trigger.
//
// Only that answer is remembered: any other error is looked up again on
// the next want. A flow's queued wants are not bounded here; each comes
// from a walk the kernel holds for its wait, so a flow queues no more
// than its walkers make in that time.
const unknownFor = 2 * time.Second

// want is one flow a path walk waits for, as this process sees it.
type want struct {
	dir string
	pid int32
}

// OpenWanted opens the queue of the mxlfs holding domain. It takes the
// first entry without waiting, so a module without MXLFS_IOC_WANTED_NEXT
// fails here rather than once Run runs.
func OpenWanted(domain string) (*Wanted, error) {
	mount, err := MountOf(domain)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(domain)
	if err != nil {
		return nil, err
	}
	w, err := newWanted(mount, f, wantedNext(f))
	if err != nil {
		f.Close()
		return nil, err
	}
	return w, nil
}

// wantedNext is MXLFS_IOC_WANTED_NEXT on f.
func wantedNext(f *os.File) func(req *wantedReq) error {
	return func(req *wantedReq) error {
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), iocWantedNext, uintptr(unsafe.Pointer(req)))
		if errno != 0 {
			return errno
		}
		return nil
	}
}

// newWanted probes the queue next reads, on f, the directory of mount's
// root.
func newWanted(mount Mount, f *os.File, next func(req *wantedReq) error) (*Wanted, error) {
	w := &Wanted{mount: mount, f: f, next: next}
	req := wantedReq{} // a zero timeout takes a queued entry, or none
	switch err := w.next(&req); {
	case err == nil:
		w.first = &req
	case errors.Is(err, unix.ETIMEDOUT), errors.Is(err, unix.EINTR):
	default:
		return nil, fmt.Errorf("MXLFS_IOC_WANTED_NEXT: %w", err)
	}
	return w, nil
}

// Run starts a mirror for each flow a path walk waits for, until ctx
// ends, waits for the requests it started, and closes the queue. A flow
// nobody publishes yet gets none; the walk then waits until its
// placeholder appears, or fails when wait= runs out. claim, when set, is
// offered each wanted flow directory first and takes it when it reports
// true: a redundancy set's output is merged here, not mirrored. A walk by
// a process ours reports as mxl-k8s's own is no reader and starts nothing.
//
// A flow's wants are handled one at a time and at most wantedHandlers
// flows at once, so only that many slow flows hold the queue. A want for
// a flow answered not known cluster-wide within unknownFor is dropped.
func (w *Wanted) Run(ctx context.Context, d Materializer, claim func(ctx context.Context, flowDir string) bool,
	ours func(ctx context.Context, pid int32) bool, l logr.Logger) error {
	defer w.Close()
	now := w.now
	if now == nil {
		now = time.Now
	}
	var (
		mu      sync.Mutex
		unknown = map[string]time.Time{} // flow directory -> when it was answered
	)
	recent := func(dir string) bool {
		mu.Lock()
		defer mu.Unlock()
		at, ok := unknown[dir]
		return ok && now().Sub(at) < unknownFor
	}
	remember := func(dir string) {
		mu.Lock()
		defer mu.Unlock()
		t := now()
		for k, at := range unknown {
			if t.Sub(at) >= unknownFor {
				delete(unknown, k)
			}
		}
		unknown[dir] = t
	}

	wants := make(chan want)
	done := make(chan struct{})
	go func() {
		defer close(done)
		keyed.Run(ctx, wants, wantedHandlers, func(x want) string { return x.dir }, func(x want) {
			if recent(x.dir) {
				return
			}
			if errors.Is(wanted(ctx, x.dir, x.pid, d, claim, ours, l), intent.ErrFlowNotKnown) {
				remember(x.dir)
			}
		})
	}()
	defer func() {
		close(wants)
		<-done
	}()
	handle := func(req *wantedReq) {
		local, ok := w.mount.Local(unix.ByteSliceToString(req.Path[:]))
		if !ok {
			return
		}
		select {
		case wants <- want{dir: local, pid: int32(req.PID)}:
		case <-ctx.Done():
		}
	}
	if w.first != nil {
		handle(w.first)
	}
	for ctx.Err() == nil {
		req := wantedReq{TimeoutMs: 1000}
		if err := w.next(&req); err != nil {
			if errors.Is(err, unix.ETIMEDOUT) || errors.Is(err, unix.EINTR) {
				continue
			}
			return fmt.Errorf("MXLFS_IOC_WANTED_NEXT: %w", err)
		}
		handle(&req)
	}
	return ctx.Err()
}

// Close releases a queue Run never ran.
func (w *Wanted) Close() error {
	if w.f == nil {
		return nil
	}
	return w.f.Close()
}

// wanted handles one flow a path walk waits for: nothing when the walker
// is mxl-k8s's own process, the claim when it takes the flow, a mirror
// otherwise. It returns why no mirror was started, when one was asked for.
func wanted(ctx context.Context, flowDir string, pid int32, d Materializer,
	claim func(ctx context.Context, flowDir string) bool, ours func(ctx context.Context, pid int32) bool, l logr.Logger) error {
	if ours != nil && ours(ctx, pid) {
		return nil
	}
	if claim != nil && claim(ctx, flowDir) {
		return nil
	}
	err := d.Materialize(ctx, pid, filepath.Join(flowDir, "data"))
	if err != nil {
		l.Info("wanted flow, no mirror yet", "path", flowDir, "pid", pid, "reason", err.Error())
	}
	return err
}

// Locations is what a placeholder marker change asks of the publisher.
type Locations interface {
	PublishAppeared(ctx context.Context, dirName string) error
	PublishVanished(ctx context.Context, dirName string) error
}

// MarkerChanged publishes a placeholder marker change for flow id: a
// marker that goes leaves a location, a mirror's copy or a local
// producer's flow, and one that comes back, when the mirror filling the
// placeholder is deleted, leaves a directory that is no copy any more,
// though the gateway still holds it open.
func MarkerChanged(ctx context.Context, p Locations, id string, created bool) error {
	dir := id + ".mxl-flow"
	if created {
		return p.PublishVanished(ctx, dir)
	}
	return p.PublishAppeared(ctx, dir)
}

// MarkerDir creates the placeholder marker directory of domain, so its
// removals can be watched before the first placeholder exists.
func MarkerDir(domain string) (string, error) {
	dir := filepath.Join(domain, mxlv1alpha1.PlaceholderMarkerDir)
	return dir, os.MkdirAll(dir, 0o755)
}
