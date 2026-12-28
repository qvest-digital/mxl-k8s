package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/qvest-digital/mxl-k8s/agent/internal/config"
	"github.com/qvest-digital/mxl-k8s/agent/internal/csi"
	"github.com/qvest-digital/mxl-k8s/agent/internal/domainfs"
	"github.com/qvest-digital/mxl-k8s/agent/internal/domainpublisher"
	"github.com/qvest-digital/mxl-k8s/agent/internal/fanotify"
	"github.com/qvest-digital/mxl-k8s/agent/internal/flowpublisher"
	"github.com/qvest-digital/mxl-k8s/agent/internal/intent"
	"github.com/qvest-digital/mxl-k8s/agent/internal/intentsock"
	"github.com/qvest-digital/mxl-k8s/agent/internal/keyed"
	"github.com/qvest-digital/mxl-k8s/agent/internal/mxlfsmount"
	"github.com/qvest-digital/mxl-k8s/agent/internal/mxlfswatch"
	"github.com/qvest-digital/mxl-k8s/agent/internal/numarelease"
	"github.com/qvest-digital/mxl-k8s/agent/internal/observed"
	"github.com/qvest-digital/mxl-k8s/agent/internal/originlease"
	"github.com/qvest-digital/mxl-k8s/agent/internal/redundancy"
	"github.com/qvest-digital/mxl-k8s/agent/internal/shiminstall"
	"github.com/qvest-digital/mxl-k8s/agent/internal/statfs"
	"github.com/qvest-digital/mxl-k8s/agent/internal/tracker"
	apimxlfs "github.com/qvest-digital/mxl-k8s/api/mxlfs"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(mxlv1alpha1.AddToScheme(scheme))
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		setupLog.Error(err, "agent exited with error")
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("mxl-domain-agent", flag.ContinueOnError)
	zapOpts := zap.Options{Development: false}
	zapOpts.BindFlags(fs)
	cfg, err := config.FromFlags(fs, args)
	if err != nil {
		return err
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	// Before anything that can block on the apiserver: the shim is
	// node-local, and a consumer pod may already be waiting on it.
	if cfg.ShimPath != "" {
		if err := shiminstall.Install(shiminstall.ImagePath, cfg.ShimPath); err != nil {
			return fmt.Errorf("install intent shim: %w", err)
		}
	}

	restCfg, err := clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
	if err != nil {
		return fmt.Errorf("build kubeconfig: %w", err)
	}
	clients, err := newClients(restCfg, scheme, float32(cfg.KubeAPIQPS), cfg.KubeAPIBurst,
		float32(cfg.IntentAPIQPS), cfg.IntentAPIBurst)
	if err != nil {
		return err
	}
	kClient := clients.main

	ctx, cancel := context.WithCancel(ctrl.SetupSignalHandler())
	defer cancel()

	// fanotify-readiness flag, observable by the domain publisher.
	var ready atomic.Bool

	leaseMgr := originlease.New(kClient, cfg.NodeName)
	flowPub, sets := newFlowPublisher(cfg, kClient, leaseMgr)

	// Every domain written on the node other than the primary gets its own
	// tracker: a fanotify mark, a flow publisher and its lease loops, the
	// same set the primary domain gets below, and on mxlfs what runMxlfs
	// starts. Each starts as its domain is materialised, below.
	root := filepath.Dir(filepath.Clean(cfg.DomainPath))
	primaryDir := filepath.Base(filepath.Clean(cfg.DomainPath))
	trackers := &tracker.Manager{PrimaryDir: primaryDir}
	defer trackers.StopAll()

	var domainsMu sync.Mutex
	current := intent.Domains{Root: root, Primary: primaryDir, ByDir: map[string]string{}}

	pods := clients.pods(cfg.NodeName)
	ns, nsErr := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	namespace := strings.TrimSpace(string(ns))
	own := ownPod(namespace)
	var producer, ourWriter func(ctx context.Context, pid int32) bool
	if cfg.Mxlfs {
		p, err := newProducers(pods, namespace)
		if err != nil {
			if nsErr != nil {
				err = fmt.Errorf("%w (reading the service account namespace: %v)", err, nsErr)
			}
			return fmt.Errorf("--mxlfs: %w", err)
		}
		producer, ourWriter = p.Producer, p.Ours
	}
	var intentDispatcher *intent.Dispatcher
	if cfg.IntentSocketPath != "" || cfg.Mxlfs {
		intentDispatcher = clients.dispatcher(cfg, pods)
		intentDispatcher.Lease = leaseMgr
		intentDispatcher.Origin = originClaims{primary: flowPub, trackers: trackers}
		intentDispatcher.Own = own
		intentDispatcher.Domains = func() intent.Domains {
			domainsMu.Lock()
			defer domainsMu.Unlock()
			return current
		}
	}
	// A redundancy set's output is merged where a reader waits for it, in
	// whichever domain it is in, rather than mirrored.
	claim := func(ctx context.Context, flowDir string) bool {
		domainsMu.Lock()
		doms := current
		domainsMu.Unlock()
		ref, ok := doms.FlowRefFromPath(flowDir)
		if !ok {
			return false
		}
		isOutput, err := sets.Want(ctx, ref.Domain, ref.ID)
		if err != nil {
			setupLog.Error(err, "record redundancy set demand", "flowID", ref.ID)
		}
		return isOutput
	}
	scanner := &observed.Scanner{Domains: func() map[string]string {
		domainsMu.Lock()
		doms := current
		domainsMu.Unlock()
		return domainDevices(cfg.DomainPath, doms)
	}}
	// copyOpened holds one pending sweep, however many opens ask for it.
	copyOpened := make(chan struct{}, 1)
	startMxlfs := func(ctx context.Context, dir string, fp *flowpublisher.Publisher) (func(), error) {
		return runMxlfs(ctx, dir, fp, intentDispatcher, claim, ours(pods, own), func() {
			select {
			case copyOpened <- struct{}{}:
			default: // one is pending
			}
		}, readersIn(fp.Domain, intentDispatcher, scanner.ScanProcs))
	}
	tracking := domainTracking{
		Client:          kClient,
		Node:            cfg.NodeName,
		Lease:           leaseMgr,
		ObservedRefresh: cfg.ObservedRefreshInterval,
		WatchFlows: func(ctx context.Context, dir string, fp *flowpublisher.Publisher) (func(), error) {
			return watchFlows(ctx, dir, fp, ctrl.Log.WithName("tracker").WithValues("directory", dir))
		},
	}
	if cfg.Mxlfs {
		tracking.Mxlfs = &trackerMxlfs{IsMxlfs: mxlfswatch.IsMxlfs, IsOutput: sets.IsOutput, Run: startMxlfs,
			Producer: producer, Ours: ourWriter}
	}
	trackers.Start = func(ctx context.Context, name, dir string) (tracker.Tracker, error) {
		return tracking.start(ctx, name, filepath.Join(root, dir))
	}

	domainPub := domainpublisher.NewFromDomainPath(kClient, cfg.NodeName,
		cfg.DomainPath, statfs.Stats, ready.Load)
	domainPub.Tracked = trackers.Tracked
	domainPub.DirMode = cfg.DomainDirMode()
	domainPub.OnMaterialised = func(all map[string]string) {
		m := intent.Mirrored(primaryDir, all)
		byDir := make(map[string]string, len(m))
		for name, dir := range m {
			byDir[dir] = name
		}
		domainsMu.Lock()
		current = intent.Domains{Root: root, Primary: primaryDir, ByDir: byDir}
		domainsMu.Unlock()
		trackers.Sync(ctx, m)
	}
	// Every domain directory is mounted as an mxlfs before anything is
	// written into it or watched there: the primary one now, any other
	// as it is materialised. Without mxlfs a marker left by an earlier
	// run with it goes, so no gateway or exporter waits on it.
	var mounts *mxlfsmount.Mounter
	// releaseNIC is the NICs' NUMA node in flow mode, and -1 when the
	// release loop does not run.
	releaseNIC := int32(-1)
	if cfg.Mxlfs {
		if err := requireKind(kClient.RESTMapper(), "MxlFlowRedundancySet"); err != nil {
			return fmt.Errorf("--mxlfs needs the redundancy set CRD: %w", err)
		}
		var numaNode string
		numaNode, releaseNIC = numaPlacement(cfg, kClient)
		mounts = &mxlfsmount.Mounter{
			Fallback:        mxlfsmount.NodeEvent(kClient, cfg.NodeName, setupLog),
			Huge:            cfg.MxlfsHuge,
			HugeRefused:     mxlfsmount.HugeRefusedEvent(kClient, cfg.NodeName, setupLog),
			NumaNode:        numaNode,
			NumaNodeRefused: mxlfsmount.NumaNodeRefusedEvent(kClient, cfg.NodeName, setupLog),
			Mode:            cfg.DomainMode,
			Log:             ctrl.Log.WithName("mxlfsmount"),
		}
		if err := mounts.Ensure(cfg.DomainPath); err != nil {
			return err
		}
		domainPub.Apply = func(base string, spec *mxlv1alpha1.MxlDomainSpec, mode os.FileMode) (domainfs.Result, error) {
			if err := mounts.Ensure(filepath.Join(base, spec.Path())); err != nil {
				return domainfs.Result{}, err
			}
			return domainfs.Apply(base, spec, mode)
		}
	} else if err := mxlfsmount.ClearReady(root); err != nil {
		setupLog.Error(err, "remove mxlfs ready marker")
	}

	// Before the fanotify mark: the mirrored directory is one of the
	// domains, and a fresh node has none yet. A failure here is logged,
	// not fatal -- the sync loop retries, and the mark below fails
	// loudly if the directory is still missing.
	if err := domainPub.Sync(ctx); err != nil {
		setupLog.Error(err, "initial domain sync failed")
	}
	// The gateway and the exporter wait for this before they open a
	// domain, so they never hold the directory beneath a later mount.
	if mounts != nil {
		if err := mxlfsmount.MarkReady(root); err != nil {
			return fmt.Errorf("write mxlfs ready marker: %w", err)
		}
	}

	// Only once the domain is mounted can it be told to be on mxlfs, the
	// same test a tracked domain gets.
	primaryOnMxlfs := tracking.Mxlfs.on(cfg.DomainPath, flowPub)

	if err := flowPub.InitialSync(ctx); err != nil {
		// Initial sync failures are logged, not fatal -- the fanotify
		// stream will reconcile when entries change.
		setupLog.Error(err, "initial flow sync failed")
	}

	w, err := fanotify.New()
	if err != nil {
		return fmt.Errorf("fanotify init: %w", err)
	}
	defer w.Close()
	if err := w.MarkInode(cfg.DomainPath,
		fanotify.MaskCreate|fanotify.MaskMovedTo|fanotify.MaskDelete|fanotify.MaskMovedFrom|fanotify.MaskOnDir,
	); err != nil {
		return fmt.Errorf("fanotify mark %s: %w", cfg.DomainPath, err)
	}
	ready.Store(true)

	events := make(chan fanotify.Event, 32)
	watchErr := make(chan error, 1)
	go func() { watchErr <- w.Run(ctx, events) }()

	go runDispatcher(ctx, events, flowPub)

	go runProbes(ctx, cfg.ProbeAddr, &ready)

	go domainPub.RunSyncLoop(ctx, cfg.ResyncPeriod)

	go flowPub.RunRenewLoop(ctx, originlease.DefaultRenewInterval)

	go flowPub.RunLocalRescan(ctx, 30*time.Second)

	if cfg.IntentSocketPath != "" {
		intentServer := &intentsock.Server{
			SocketPath: cfg.IntentSocketPath,
			Dispatcher: intentDispatcher,
		}
		go func() {
			if err := intentServer.Run(ctx); err != nil {
				setupLog.Error(err, "intent socket exited")
			}
		}()
	}

	if primaryOnMxlfs {
		if _, err := startMxlfs(ctx, cfg.DomainPath, flowPub); err != nil {
			return err
		}
	}

	// One loop for the two sweeps that read flow use, so a tick walks
	// /proc once, and only when one of them needs it: each scans after
	// it has found something on the node to decide about. The operator
	// waits mirror.RequestorHandover for the handover before it collects
	// a mirror whose requestor has gone, so the period has to stay well
	// inside it. A pod that opens a copy late in that wait would be
	// missed by the period alone, so such an open brings a handover
	// forward. One the operator is faster than is found by RunUnfilled.
	if sets != nil || intentDispatcher != nil {
		handOver := func(scan func() (map[string][]observed.Use, error)) {
			if intentDispatcher == nil {
				return
			}
			if err := intentDispatcher.HandOver(ctx, scan); err != nil {
				setupLog.Error(err, "hand mirrors to the pods still reading them")
			}
		}
		// Once at the start, so mirrors created before it are remembered.
		select {
		case copyOpened <- struct{}{}:
		default:
		}
		go runSweeps(ctx, 10*time.Second, copyOpened, 200*time.Millisecond, time.Second, func() {
			scan := sync.OnceValues(scanner.Scan)
			if sets != nil {
				inUse := func() (map[mxlv1alpha1.FlowRef]bool, error) {
					return flowsInUse(ctx, kClient, cfg.NodeName, own, scan)
				}
				if err := sets.Release(ctx, inUse, redundancy.ReleaseGrace); err != nil {
					setupLog.Error(err, "release unused redundancy set outputs")
				}
			}
			handOver(scan)
		}, func() { handOver(scanner.Scan) })
	}

	if releaseNIC >= 0 {
		loop := numarelease.New(cfg.NodeName)
		loop.Procs = scanner.ScanProcs
		loop.Ours = func(ctx context.Context) (map[string]bool, error) {
			return ownPodUIDs(ctx, kClient, cfg.NodeName, own)
		}
		loop.Domains = func() map[string]string {
			domainsMu.Lock()
			doms := current
			domainsMu.Unlock()
			return domainDirs(cfg.DomainPath, doms)
		}
		loop.Event = flowEvent(kClient, cfg.NodeName, ctrl.Log.WithName("numarelease"))
		loop.Delay, loop.Rate = cfg.MxlfsNumaReleaseDelay, cfg.ReleaseRate()
		loop.Log = ctrl.Log.WithName("numarelease")
		reg := prometheus.NewRegistry()
		reg.MustRegister(loop)
		go serveMetrics(ctx, cfg.MetricsAddr, reg)
		go loop.Run(ctx, cfg.MxlfsNumaReleasePeriod)
	}

	if cfg.ClaimStatusLabel != "" {
		claims := &observed.ClaimWriter{
			Client:   kClient,
			NodeName: cfg.NodeName,
			Label:    cfg.ClaimStatusLabel,
			Log:      ctrl.Log.WithName("observed"),
			Scanner:  scanner,
		}
		go claims.Run(ctx, 10*time.Second)
	}

	if cfg.CSIEndpoint != "" {
		plugin := &csi.Plugin{
			NodeName: cfg.NodeName,
			Mounter:  csi.SysMounter{},
			Ready:    csiReady(mounts),
			DomainDir: func(ctx context.Context, domain string) (string, error) {
				if domain == "" {
					return cfg.DomainPath, nil
				}
				var d mxlv1alpha1.MxlDomain
				if err := kClient.Get(ctx, client.ObjectKey{Name: domain}, &d); err != nil {
					return "", err
				}
				return filepath.Join(filepath.Dir(cfg.DomainPath), d.Spec.Path()), nil
			},
		}
		go func() {
			if err := plugin.Serve(ctx, cfg.CSIEndpoint); err != nil && ctx.Err() == nil {
				setupLog.Error(err, "CSI node plugin exited")
			}
		}()
	}

	setupLog.Info("agent started",
		"node", cfg.NodeName,
		"domainPath", cfg.DomainPath,
		"probeAddr", cfg.ProbeAddr,
		"resyncPeriod", cfg.ResyncPeriod,
		"intentSocket", cfg.IntentSocketPath,
		"shimPath", cfg.ShimPath)

	select {
	case <-ctx.Done():
	case err := <-watchErr:
		if err != nil && ctx.Err() == nil {
			return fmt.Errorf("fanotify watcher: %w", err)
		}
	}

	// Release every Lease this node currently holds so the operator's
	// freshness check sees the Origins drop immediately on graceful
	// shutdown. Without this the Leases sit unrenewed and the operator
	// only notices after the 30s window elapses - well past pod
	// eviction in the common case. Bounded to 5s so a partitioned
	// apiserver does not stretch terminationGracePeriodSeconds.
	releaseCtx, cancelRelease := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRelease()
	if err := flowPub.ReleaseAll(releaseCtx); err != nil {
		setupLog.Error(err, "release leases on shutdown")
	}
	return nil
}

// newFlowPublisher builds the primary domain's flow publisher. With
// mxlfs it keeps redundancy set outputs out of what it publishes, and
// the sets it consults are returned; without, it publishes every flow
// and asks the API server about no set.
func newFlowPublisher(cfg *config.Config, c client.Client, lease *originlease.Manager) (*flowpublisher.Publisher, *redundancy.Sets) {
	fp := &flowpublisher.Publisher{
		Client:          c,
		DomainPath:      cfg.DomainPath,
		NodeName:        cfg.NodeName,
		Lease:           lease,
		ObservedRefresh: cfg.ObservedRefreshInterval,
	}
	if !cfg.Mxlfs {
		return fp, nil
	}
	sets := &redundancy.Sets{Client: c, NodeName: cfg.NodeName}
	fp.IsOutput = sets.IsOutput
	return fp, sets
}

// csiReady holds a pod's bind of a domain until the domain is mounted or
// known to stay plain. Without mxlfs nothing is mounted, and nothing waits.
func csiReady(mounts *mxlfsmount.Mounter) func(dir string) bool {
	if mounts == nil {
		return nil
	}
	return mounts.Decided
}

// requireKind fails when the API server does not serve kind: every
// request for it would fail for as long as the agent runs.
func requireKind(mapper meta.RESTMapper, kind string) error {
	gk := schema.GroupKind{Group: mxlv1alpha1.GroupVersion.Group, Kind: kind}
	if _, err := mapper.RESTMapping(gk, mxlv1alpha1.GroupVersion.Version); err != nil {
		return fmt.Errorf("%s is not served (is its CRD installed?): %w", gk, err)
	}
	return nil
}

// flowEventHandlers bounds how many flows' events a domain's watch
// handles at once. Each handler makes API calls.
const flowEventHandlers = 8

// eventName keys a fanotify event by the directory entry it names: one
// flow, whose events are handled in order.
func eventName(ev fanotify.Event) string { return ev.Name }

// flowLocations is what a flow directory's appearance and removal ask
// of the publisher.
type flowLocations interface {
	PublishAppeared(ctx context.Context, dirName string) error
	PublishVanished(ctx context.Context, dirName string) error
}

// runDispatcher routes fanotify events to the flow publisher, each
// flow's apart from the others'.
func runDispatcher(ctx context.Context, in <-chan fanotify.Event, fp flowLocations) {
	l := ctrl.Log.WithName("dispatcher")
	keyed.Run(ctx, in, flowEventHandlers, eventName, func(ev fanotify.Event) {
		switch {
		case ev.IsCreate():
			if err := fp.PublishAppeared(ctx, ev.Name); err != nil {
				l.Error(err, "PublishAppeared", "name", ev.Name)
			}
		case ev.IsRemove():
			if err := fp.PublishVanished(ctx, ev.Name); err != nil {
				l.Error(err, "PublishVanished", "name", ev.Name)
			}
		}
	})
}

// runMarkers publishes placeholder marker changes, each flow's apart
// from the others', and hands on to unfilled each flow whose marker came.
func runMarkers(ctx context.Context, in <-chan fanotify.Event, fp mxlfswatch.Locations, unfilled chan<- string, l logr.Logger) {
	keyed.Run(ctx, in, flowEventHandlers, eventName, func(ev fanotify.Event) {
		if err := mxlfswatch.MarkerChanged(ctx, fp, ev.Name, ev.IsCreate()); err != nil {
			l.Error(err, "publish placeholder change", "flowID", ev.Name)
		}
		if ev.IsCreate() {
			select {
			case unfilled <- ev.Name:
			case <-ctx.Done():
			}
		}
	})
}

// runProbes serves /healthz and /readyz on addr. /readyz returns 503
// until fanotify is initialized.
func runProbes(ctx context.Context, addr string, ready *atomic.Bool) {
	l := ctrl.Log.WithName("probes")
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "fanotify not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		l.Error(err, "probe server exited")
	}
}

// domainTracking starts the tracker of one domain other than the primary.
type domainTracking struct {
	Client client.Client
	Node   string
	Lease  flowpublisher.LeaseRenewer
	// ObservedRefresh is the publisher's.
	ObservedRefresh time.Duration
	// WatchFlows feeds fp the flow directories coming and going in dir
	// until ctx ends. It returns once they are watched, with what waits
	// for the watch to end.
	WatchFlows func(ctx context.Context, dir string, fp *flowpublisher.Publisher) (wait func(), err error)
	// Mxlfs is nil without --mxlfs.
	Mxlfs *trackerMxlfs
}

// trackerMxlfs is what a tracked domain on mxlfs gets beyond its flow
// watch: the same placeholder and redundancy set handling as the
// primary domain.
type trackerMxlfs struct {
	IsMxlfs  func(dir string) bool
	IsOutput func(ctx context.Context, domain, flowID string) (bool, error)
	// Run starts runMxlfs for dir and returns what waits for it to end
	// once ctx has, or fails with none of it running.
	Run func(ctx context.Context, dir string, fp *flowpublisher.Publisher) (wait func(), err error)
	// Producer and Ours are the publisher's.
	Producer, Ours func(ctx context.Context, pid int32) bool
}

// on reports whether dir is on mxlfs, and if it is gives fp what a
// domain on mxlfs needs. Nil, without --mxlfs, no domain is.
func (m *trackerMxlfs) on(dir string, fp *flowpublisher.Publisher) bool {
	if m == nil || !m.IsMxlfs(dir) {
		return false
	}
	fp.IsOutput = m.IsOutput
	fp.Producer, fp.Ours = m.Producer, m.Ours
	return true
}

// start tracks the flows of the domain name in dir: the same fanotify
// mark, flow publisher and lease loops the primary domain gets, and on
// mxlfs what runMxlfs starts. It returns once all of it is in place, so a
// domain is reported mirrored only when its flows are being tracked. When
// any of it fails, what started ends, the leases the initial sync took
// are released, and the error leaves the domain for the next sync.
func (d domainTracking) start(ctx context.Context, name, dir string) (tracker.Tracker, error) {
	l := ctrl.Log.WithName("tracker").WithValues("domain", name, "directory", dir)
	fp := &flowpublisher.Publisher{
		Client:          d.Client,
		DomainPath:      dir,
		Domain:          name,
		NodeName:        d.Node,
		Lease:           d.Lease,
		ObservedRefresh: d.ObservedRefresh,
	}
	onMxlfs := d.Mxlfs.on(dir, fp)

	tctx, cancel := context.WithCancel(ctx)
	waitWatch, err := d.WatchFlows(tctx, dir, fp)
	if err != nil {
		cancel()
		return tracker.Tracker{}, err
	}
	if err := fp.InitialSync(tctx); err != nil {
		l.Error(err, "initial flow sync failed")
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); fp.RunRenewLoop(tctx, originlease.DefaultRenewInterval) }()
	go func() { defer wg.Done(); fp.RunLocalRescan(tctx, 30*time.Second) }()
	// The node no longer serves this domain's flows as their origin.
	release := func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer rcancel()
		if err := fp.ReleaseAll(rctx); err != nil {
			l.Error(err, "releasing leases")
		}
	}
	waitMxlfs := func() {}
	if onMxlfs {
		if waitMxlfs, err = d.Mxlfs.Run(tctx, dir, fp); err != nil {
			cancel()
			wg.Wait()
			waitWatch()
			release()
			return tracker.Tracker{}, err
		}
	}
	l.Info("tracking domain", "mxlfs", onMxlfs)

	stop := func() {
		cancel()
		wg.Wait()
		waitWatch()
		waitMxlfs()
		release()
		l.Info("stopped tracking domain")
	}
	return tracker.Tracker{Stop: stop, ClaimOrigin: fp.ClaimOrigin}, nil
}

// watchFlows marks dir for flow directories coming and going and feeds
// them to fp until ctx ends.
func watchFlows(ctx context.Context, dir string, fp *flowpublisher.Publisher, l logr.Logger) (func(), error) {
	w, err := fanotify.New()
	if err != nil {
		return nil, fmt.Errorf("fanotify init: %w", err)
	}
	if err := w.MarkInode(dir,
		fanotify.MaskCreate|fanotify.MaskMovedTo|fanotify.MaskDelete|fanotify.MaskMovedFrom|fanotify.MaskOnDir,
	); err != nil {
		w.Close()
		return nil, fmt.Errorf("fanotify mark %s: %w", dir, err)
	}
	events := make(chan fanotify.Event, 32)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// Run closes events when it returns, which ends the dispatcher.
		if err := w.Run(ctx, events); err != nil && ctx.Err() == nil {
			l.Error(err, "fanotify watcher")
		}
	}()
	go func() { defer wg.Done(); runDispatcher(ctx, events, fp) }()
	return func() { wg.Wait(); w.Close() }, nil
}

// originClaims sends a producer's claim to the publisher of its flow's
// domain: the primary one, or the tracker of any other.
type originClaims struct {
	primary  *flowpublisher.Publisher
	trackers *tracker.Manager
}

func (o originClaims) ClaimOrigin(ctx context.Context, ref mxlv1alpha1.FlowRef) error {
	if ref.Domain == "" {
		return o.primary.ClaimOrigin(ctx, ref.ID)
	}
	return o.trackers.ClaimOrigin(ctx, ref.Domain, ref.ID)
}

// ownComponents are the mxl-k8s components that open placeholders: the
// gateway creating and filling them, the exporter reading them.
var ownComponents = map[string]bool{"agent": true, "gateway": true, "exporter": true}

// ownPod reports a pod as mxl-k8s's own when it is one of ownComponents
// in the agent's namespace. Any other pod there is a consumer like any
// other.
func ownPod(namespace string) func(*corev1.Pod) bool {
	return func(pod *corev1.Pod) bool {
		return pod.Namespace == namespace && ownComponents[pod.Labels["app.kubernetes.io/component"]]
	}
}

// ours reports a pid as mxl-k8s's own when own reports its pod so. A pid
// whose pod cannot be resolved is not known to be ours: the dispatcher
// resolves it again and reports why no mirror starts.
func ours(pods interface {
	PodForPID(ctx context.Context, pid int32) (*corev1.Pod, error)
}, own func(*corev1.Pod) bool) func(ctx context.Context, pid int32) bool {
	return func(ctx context.Context, pid int32) bool {
		pod, err := pods.PodForPID(ctx, pid)
		return err == nil && own(pod)
	}
}

// maxProducerUIDs bounds the pods producers remembers. Past it the
// memory starts over, which costs one lookup per pod still writing.
const maxProducerUIDs = 1024

// producers tells a producer's pid from mxl-k8s's own by the pod it runs
// in. The rescan asks about every writer of every copy on the node each
// pass and the pod client is uncached, so a pid is resolved to its pod's
// UID through /proc and each UID is looked up once: a pod's namespace
// never changes, and its component label is not expected to.
type producers struct {
	pods interface {
		UIDForPID(pid int32) (string, error)
		PodForUID(ctx context.Context, uid string) (*corev1.Pod, error)
	}
	own func(*corev1.Pod) bool

	mu    sync.Mutex
	byUID map[string]bool
}

// newProducers needs the agent's namespace: without it no pod is
// mxl-k8s's own, and the gateway filling every mirror copy on the node
// would read as a producer of it.
func newProducers(pods interface {
	UIDForPID(pid int32) (string, error)
	PodForUID(ctx context.Context, uid string) (*corev1.Pod, error)
}, namespace string) (*producers, error) {
	if namespace == "" {
		return nil, errors.New("the agent's namespace is unknown, so its own pods cannot be told from producers")
	}
	return &producers{pods: pods, own: ownPod(namespace), byUID: map[string]bool{}}, nil
}

// Producer reports a pid as a producer's when it runs in a pod that is
// not mxl-k8s's own. One whose pod does not resolve is no evidence, and
// is asked about again next time: an Origin claimed for a mirror copy is
// not demoted by a later publish.
func (p *producers) Producer(ctx context.Context, pid int32) bool {
	uid, err := p.pods.UIDForPID(pid)
	if err != nil {
		return false
	}
	p.mu.Lock()
	known, ok := p.byUID[uid]
	p.mu.Unlock()
	if ok {
		return known
	}
	pod, err := p.pods.PodForUID(ctx, uid)
	if err != nil {
		return false
	}
	known = !p.own(pod)
	p.mu.Lock()
	if len(p.byUID) >= maxProducerUIDs {
		clear(p.byUID)
	}
	p.byUID[uid] = known
	p.mu.Unlock()
	return known
}

// Ours reports a pid as mxl-k8s's own when it runs in one of its pods.
// One whose pod does not resolve is not.
func (p *producers) Ours(ctx context.Context, pid int32) bool {
	// Producer resolves the pod and remembers which it is.
	if p.Producer(ctx, pid) {
		return false
	}
	uid, err := p.pods.UIDForPID(pid)
	if err != nil {
		return false
	}
	p.mu.Lock()
	producer, resolved := p.byUID[uid]
	p.mu.Unlock()
	return resolved && !producer
}

// domainDevices maps each domain directory's device to the domain's name,
// as the scanner reports flows in. The primary domain's flows are spelled
// with no domain name, as redundancy sets and every other object name
// them, though an MxlDomain materialises it too.
func domainDevices(primary string, doms intent.Domains) map[string]string {
	byDev := map[string]string{}
	for dir, name := range doms.ByDir {
		if dir == doms.Primary {
			continue
		}
		if dev, err := observed.Device(filepath.Join(doms.Root, dir)); err == nil {
			byDev[dev] = name
		}
	}
	if dev, err := observed.Device(primary); err == nil {
		byDev[dev] = ""
	}
	return byDev
}

// numaPlacement resolves the numa_node= option every domain is mounted
// with, and in flow mode the NICs' NUMA node the release loop runs
// against, -1 when it does not run. Node mode resolves
// --mxlfs-numa-placement-node-default as numa_node= takes it. Flow mode
// needs the RDMA devices to agree on one node, or acts as off and says
// so on the Node; flow default nic then mounts with that node, except on
// a host of one node, where every page is on it anyway.
func numaPlacement(cfg *config.Config, c client.Client) (string, int32) {
	return numaPlacementFrom(cfg, apimxlfs.RDMAClass, apimxlfs.OnlineNodes,
		mxlfsmount.NumaNodeUnresolvedEvent(c, cfg.NodeName, setupLog),
		mxlfsmount.NumaFlowUnresolvedEvent(c, cfg.NodeName, setupLog))
}

func numaPlacementFrom(cfg *config.Config, class, online string, unresolved, flowUnresolved func(string, error)) (string, int32) {
	switch cfg.MxlfsNumaMode {
	case config.NumaNode:
		numaNode, err := mxlfsmount.ResolveNumaNode(cfg.MxlfsNumaNodeDefault, class, online,
			func(dir string, err error) {
				setupLog.Error(err, "mxlfs domains are mounted without numa_node=",
					"mxlfs-numa-placement-node-default", cfg.MxlfsNumaNodeDefault)
				unresolved(dir, err)
			})
		if errors.Is(err, mxlfsmount.ErrOneNode) {
			setupLog.Info("mxlfs domains are mounted without numa_node=", "reason", err.Error())
		} else if numaNode != "" && cfg.MxlfsNumaNodeDefault == "auto" {
			setupLog.Info("mxlfs domains are mounted with the NUMA node of the RDMA devices",
				"numa_node", numaNode)
		}
		return numaNode, -1
	case config.NumaFlow:
		nic, err := apimxlfs.HostNICNode(class, online)
		if err != nil {
			setupLog.Error(err, "flow placement acts as off: the NICs give no single NUMA node")
			flowUnresolved(class, err)
			return "", -1
		}
		setupLog.Info("rings are placed per flow", "nicNumaNode", nic, "default", cfg.MxlfsNumaFlowDefault)
		if _, one := apimxlfs.SingleOnlineNode(online); cfg.MxlfsNumaFlowDefault == "nic" && !one {
			return strconv.Itoa(int(nic)), nic
		}
		return "", nic
	}
	return "", -1
}

// domainDirs maps every domain name, empty for the primary, to its
// directory.
func domainDirs(primary string, doms intent.Domains) map[string]string {
	out := map[string]string{"": primary}
	for dir, name := range doms.ByDir {
		if dir != doms.Primary {
			out[name] = filepath.Join(doms.Root, dir)
		}
	}
	return out
}

// ownPodUIDs returns the UIDs of mxl-k8s's own pods on node.
func ownPodUIDs(ctx context.Context, c client.Client, node string, own func(*corev1.Pod) bool) (map[string]bool, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.MatchingFields{"spec.nodeName": node}); err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, p := range pods.Items {
		if own(&p) {
			out[string(p.UID)] = true
		}
	}
	return out, nil
}

// flowEvent records an event on an MxlFlow.
func flowEvent(c client.Client, node string, log logr.Logger) func(mxlv1alpha1.FlowRef, string, string, string) {
	return func(ref mxlv1alpha1.FlowRef, kind, reason, message string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		obj := corev1.ObjectReference{APIVersion: mxlv1alpha1.GroupVersion.String(), Kind: "MxlFlow", Name: ref.Name()}
		var f mxlv1alpha1.MxlFlow
		if err := c.Get(ctx, client.ObjectKey{Name: ref.Name()}, &f); err == nil {
			obj.UID = f.UID
		}
		now := metav1.NewTime(time.Now())
		ev := &corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{GenerateName: ref.Name() + ".", Namespace: metav1.NamespaceDefault},
			InvolvedObject: obj,
			Reason:         reason,
			Message:        message,
			Type:           kind,
			Source:         corev1.EventSource{Component: "mxl-domain-agent", Host: node},
			FirstTimestamp: now,
			LastTimestamp:  now,
			Count:          1,
		}
		if err := c.Create(ctx, ev); err != nil {
			log.Error(err, "record event", "reason", reason, "flow", ref.Name())
		}
	}
}

// serveMetrics serves reg on addr until ctx is done.
func serveMetrics(ctx context.Context, addr string, reg *prometheus.Registry) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		ctrl.Log.WithName("metrics").Error(err, "metrics server exited")
	}
}

// runSweeps calls sweep every period, and opened once settle has passed
// since a copy was opened, never both at a time. settle lets the reader
// map the ring it opened, which is what a sweep sees, and makes one sweep
// of a burst of opens. opened is called at most once per spacing.
func runSweeps(ctx context.Context, period time.Duration, copyOpened <-chan struct{}, settle, spacing time.Duration, sweep, opened func()) {
	t := time.NewTicker(period)
	defer t.Stop()
	var settled <-chan time.Time
	var last time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sweep()
		case <-copyOpened:
			if settled == nil {
				settled = time.After(max(settle, spacing-time.Since(last)))
			}
		case <-settled:
			settled = nil
			last = time.Now()
			opened()
		}
	}
}

// flowsInUse returns the flows processes on this node map, leaving out
// mxl-k8s's own: the gateway writing a merged output and the exporter
// reading every flow would otherwise keep each output in use for good.
func flowsInUse(ctx context.Context, c client.Client, node string, own func(*corev1.Pod) bool,
	scan func() (map[string][]observed.Use, error)) (map[mxlv1alpha1.FlowRef]bool, error) {
	uses, err := scan()
	if err != nil {
		return nil, err
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.MatchingFields{"spec.nodeName": node}); err != nil {
		return nil, err
	}
	mine := map[string]bool{}
	for _, p := range pods.Items {
		if own(&p) {
			mine[string(p.UID)] = true
		}
	}
	out := map[mxlv1alpha1.FlowRef]bool{}
	for uid, us := range uses {
		if mine[uid] {
			continue
		}
		for _, u := range us {
			out[mxlv1alpha1.FlowRef{Domain: u.Domain, ID: u.FlowID}] = true
		}
	}
	return out, nil
}

// readersIn is a Trigger's Readers for the flows of domain.
func readersIn(domain string, d *intent.Dispatcher, scan func() ([]observed.ProcUse, error)) func(ctx context.Context, ids []string) (map[string]int32, error) {
	return func(ctx context.Context, ids []string) (map[string]int32, error) {
		refs := make([]mxlv1alpha1.FlowRef, len(ids))
		for i, id := range ids {
			refs[i] = mxlv1alpha1.FlowRef{Domain: domain, ID: id}
		}
		reading, err := d.StillReading(ctx, refs, scan)
		out := make(map[string]int32, len(reading))
		for ref, pid := range reading {
			out[ref.ID] = pid
		}
		return out, err
	}
}

// runMxlfs starts what a domain on mxlfs needs beyond fanotify on the
// domain directory: a mirror for every placeholder a pod opens, one for
// every flow a path walk waits for, and a publish for every placeholder
// that stops being one and every mirrored copy a producer takes over.
// Each watch is set up before it returns, so a domain whose watches
// cannot all be set up fails with nothing left running. It returns what
// waits for all of it to end once ctx has.
func runMxlfs(ctx context.Context, domain string, fp *flowpublisher.Publisher,
	d *intent.Dispatcher, claim func(context.Context, string) bool,
	ours func(ctx context.Context, pid int32) bool, copyOpened func(),
	readers func(ctx context.Context, ids []string) (map[string]int32, error)) (func(), error) {

	l := ctrl.Log.WithName("mxlfs").WithValues("domain", domain)
	markers, err := mxlfswatch.MarkerDir(domain)
	if err != nil {
		return nil, fmt.Errorf("placeholder marker directory: %w", err)
	}
	w, err := fanotify.New()
	if err != nil {
		return nil, fmt.Errorf("fanotify init: %w", err)
	}
	if err := w.MarkInode(markers, fanotify.MaskDelete|fanotify.MaskMovedFrom|fanotify.MaskCreate|fanotify.MaskMovedTo); err != nil {
		w.Close()
		return nil, fmt.Errorf("fanotify mark %s: %w", markers, err)
	}
	trigger := &mxlfswatch.Trigger{Dispatcher: d, Ours: ours, CopyOpened: copyOpened, Readers: readers, Log: l}
	opens, err := trigger.Watch(domain)
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("placeholder open watch: %w", err)
	}
	wanted, err := mxlfswatch.OpenWanted(domain)
	if err != nil {
		opens.Close()
		w.Close()
		return nil, fmt.Errorf("wanted flow queue: %w", err)
	}

	events := make(chan fanotify.Event, 32)
	var wg sync.WaitGroup
	wg.Add(6)
	unfilled := make(chan string, 32)
	go func() {
		defer wg.Done()
		if err := opens.Run(ctx); err != nil && ctx.Err() == nil {
			l.Error(err, "placeholder open watcher exited")
		}
	}()
	go func() {
		defer wg.Done()
		if err := wanted.Run(ctx, d, claim, ours, l); err != nil && ctx.Err() == nil {
			l.Error(err, "wanted flow loop exited")
		}
	}()
	go func() {
		defer wg.Done()
		defer w.Close()
		if err := w.Run(ctx, events); err != nil && ctx.Err() == nil {
			l.Error(err, "placeholder marker watcher exited")
		}
	}()
	go func() { defer wg.Done(); runMarkers(ctx, events, fp, unfilled, l) }()
	go func() { defer wg.Done(); trigger.RunUnfilled(ctx, unfilled) }()
	go func() { defer wg.Done(); fp.RunTakeoverWatch(ctx, flowpublisher.TakeoverInterval) }()
	l.Info("watching mxlfs placeholders")
	return wg.Wait, nil
}
