package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/qvest-digital/mxl-k8s/agent/internal/config"
	"github.com/qvest-digital/mxl-k8s/agent/internal/flowpublisher"
	"github.com/qvest-digital/mxl-k8s/agent/internal/intent"
	"github.com/qvest-digital/mxl-k8s/agent/internal/mxlfsmount"
	"github.com/qvest-digital/mxl-k8s/agent/internal/observed"
	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// Without mxlfs the publisher asks about no redundancy set: each flow
// that appears would otherwise cost an uncached List of a kind the agent
// then has no access to.
func TestNewFlowPublisherConsultsSetsOnlyWithMxlfs(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme).Build()

	fp, sets := newFlowPublisher(&config.Config{DomainPath: "/run/mxl/domain", NodeName: "n1"}, c, nil)
	assert.Nil(t, fp.IsOutput)
	assert.Nil(t, sets)

	fp, sets = newFlowPublisher(&config.Config{DomainPath: "/run/mxl/domain", NodeName: "n1", Mxlfs: true}, c, nil)
	assert.NotNil(t, fp.IsOutput)
	assert.NotNil(t, sets)
}

// --observed-refresh-interval reaches the publisher of the primary
// domain and of every tracked one.
func TestObservedRefreshReachesEveryPublisher(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	fp, _ := newFlowPublisher(&config.Config{DomainPath: "/run/mxl/domain", NodeName: "n1",
		ObservedRefreshInterval: 7 * time.Minute}, c, nil)
	assert.Equal(t, 7*time.Minute, fp.ObservedRefresh)

	var watched *flowpublisher.Publisher
	tracking := domainTracking{
		Client:          c,
		Node:            "n1",
		ObservedRefresh: 7 * time.Minute,
		WatchFlows: func(_ context.Context, _ string, fp *flowpublisher.Publisher) (func(), error) {
			watched = fp
			return func() {}, nil
		},
	}
	tr, err := tracking.start(context.Background(), "studio", t.TempDir())
	require.NoError(t, err)
	tr.Stop()
	require.NotNil(t, watched)
	assert.Equal(t, 7*time.Minute, watched.ObservedRefresh)
}

func TestRequireKindNamesTheMissingCRD(t *testing.T) {
	err := requireKind(meta.NewDefaultRESTMapper(nil), "MxlFlowRedundancySet")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MxlFlowRedundancySet.mxl.qvest-digital.com is not served")

	m := meta.NewDefaultRESTMapper(nil)
	m.Add(mxlv1alpha1.GroupVersion.WithKind("MxlFlowRedundancySet"), meta.RESTScopeRoot)
	require.NoError(t, requireKind(m, "MxlFlowRedundancySet"))
}

// Without mxlfs a CSI publish binds at once, as a plain directory needs
// nothing first; with it, only once the agent has decided the domain.
func TestCSIReadyWaitsOnlyWithMxlfs(t *testing.T) {
	assert.Nil(t, csiReady(nil))

	m := &mxlfsmount.Mounter{IsMxlfs: func(string) bool { return true }}
	ready := csiReady(m)
	dir := t.TempDir()
	assert.False(t, ready(dir))
	require.NoError(t, m.Ensure(dir))
	assert.True(t, ready(dir))
}

type podsByPID map[int32]*corev1.Pod

func (p podsByPID) PodForPID(_ context.Context, pid int32) (*corev1.Pod, error) {
	if pod, ok := p[pid]; ok {
		return pod, nil
	}
	return nil, errors.New("no pod")
}

// Only the components that open placeholders themselves are skipped. A
// consumer deployed into the agent's namespace still gets its mirror,
// and a pid whose pod lookup fails is not silently dropped as ours.
func TestOursIsOnlyMxlK8sComponents(t *testing.T) {
	pod := func(ns, component string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns,
			Labels: map[string]string{"app.kubernetes.io/component": component}}}
	}
	o := ours(podsByPID{
		1: pod("mxl-system", "gateway"),
		2: pod("mxl-system", "exporter"),
		3: pod("mxl-system", "agent"),
		4: pod("mxl-system", ""),
		5: pod("media", "gateway"),
	}, ownPod("mxl-system"))
	ctx := context.Background()
	assert.True(t, o(ctx, 1), "gateway")
	assert.True(t, o(ctx, 2), "exporter")
	assert.True(t, o(ctx, 3), "agent")
	assert.False(t, o(ctx, 4), "a consumer in the agent's namespace")
	assert.False(t, o(ctx, 5), "a gateway-labelled pod elsewhere")
	assert.False(t, o(ctx, 6), "a pid with no resolvable pod")
}

// pidsInPods resolves pids to pod UIDs and UIDs to pods as /proc and
// the API server would, counting the API lookups.
type pidsInPods struct {
	uid     map[int32]string
	pod     map[string]*corev1.Pod
	lookups int
}

func (p *pidsInPods) UIDForPID(pid int32) (string, error) {
	if uid, ok := p.uid[pid]; ok {
		return uid, nil
	}
	return "", errors.New("not in a pod")
}

func (p *pidsInPods) PodForUID(_ context.Context, uid string) (*corev1.Pod, error) {
	p.lookups++
	if pod, ok := p.pod[uid]; ok {
		return pod, nil
	}
	return nil, errors.New("no pod")
}

// A producer is positive evidence only: the gateway is not one, and a
// pid whose pod cannot be resolved is no evidence either way. Counting
// it would claim Origin for a mirror copy, which no later publish
// demotes. The rescan asks about every writer of every copy each pass,
// so each pod is looked up once, not once per pid per pass.
func TestProducersIsAResolvedPodThatIsNotOurs(t *testing.T) {
	pod := func(ns, component string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns,
			Labels: map[string]string{"app.kubernetes.io/component": component}}}
	}
	pods := &pidsInPods{
		uid: map[int32]string{1: "gw", 2: "gw", 3: "mf", 4: "gone"},
		pod: map[string]*corev1.Pod{"gw": pod("mxl-system", "gateway"), "mf": pod("media", "")},
	}
	p, err := newProducers(pods, "mxl-system")
	require.NoError(t, err)
	ctx := context.Background()
	for range 3 {
		assert.False(t, p.Producer(ctx, 1), "the gateway filling a mirror target")
		assert.False(t, p.Producer(ctx, 2), "another of the gateway's pids")
		assert.True(t, p.Producer(ctx, 3), "a media function")
		assert.False(t, p.Producer(ctx, 4), "a pid whose pod does not resolve")
		assert.False(t, p.Producer(ctx, 5), "a pid in no pod")
	}
	assert.Equal(t, 2+3, pods.lookups,
		"one lookup per pod that resolves; one that does not is asked about again")
}

// Ours is the other half: a pid whose pod does not resolve is no more
// mxl-k8s's own than it is a producer, so a flow it writes keeps its
// Origin.
func TestOursIsAResolvedPodOfOurs(t *testing.T) {
	pod := func(ns, component string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns,
			Labels: map[string]string{"app.kubernetes.io/component": component}}}
	}
	pods := &pidsInPods{
		uid: map[int32]string{1: "gw", 3: "mf", 4: "gone"},
		pod: map[string]*corev1.Pod{"gw": pod("mxl-system", "gateway"), "mf": pod("media", "")},
	}
	p, err := newProducers(pods, "mxl-system")
	require.NoError(t, err)
	ctx := context.Background()
	assert.True(t, p.Ours(ctx, 1), "the gateway")
	assert.False(t, p.Ours(ctx, 3), "a media function")
	assert.False(t, p.Ours(ctx, 4), "a pid whose pod does not resolve")
	assert.False(t, p.Ours(ctx, 5), "a pid in no pod")
}

// Without the agent's namespace no pod is mxl-k8s's own, and the gateway
// filling every mirror copy on the node would be taken for its producer.
func TestProducersNeedTheAgentsNamespace(t *testing.T) {
	_, err := newProducers(&pidsInPods{}, "")
	require.Error(t, err)
}

// The primary domain is materialised by an MxlDomain of its own name,
// but its flows, and the outputs of sets in it, are spelled with no
// domain name. Reported under that name, a reader of a set's output was
// never seen using it, and the node left the set every grace period:
// the output was torn down under its readers and the member mirrors
// collected.
func TestDomainDevicesSpellsThePrimaryDomainWithoutAName(t *testing.T) {
	root := t.TempDir()
	primary := filepath.Join(root, "domain")
	require.NoError(t, os.Mkdir(primary, 0o755))
	dev, err := observed.Device(primary)
	require.NoError(t, err)

	got := domainDevices(primary, intent.Domains{Root: root, Primary: "domain", ByDir: map[string]string{"domain": "default"}})
	assert.Equal(t, map[string]string{dev: ""}, got)
}

// The gateway maps the output it merges and the exporter reads every
// flow; counted as readers they would keep every output in use forever.
func TestFlowsInUseLeavesOutMxlK8sComponents(t *testing.T) {
	pod := func(name, ns, uid, node, component string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(uid),
			Labels: map[string]string{"app.kubernetes.io/component": component}}, Spec: corev1.PodSpec{NodeName: node}}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(pod("gw", "mxl-system", "gw", "n1", "gateway"), pod("exp", "mxl-system", "exp", "n1", "exporter"),
			pod("viewer", "media", "viewer", "n1", "")).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
			return []string{o.(*corev1.Pod).Spec.NodeName}
		}).Build()
	const merged, other = "33333333-3333-4333-8333-333333333333", "44444444-4444-4444-8444-444444444444"
	scan := func() (map[string][]observed.Use, error) {
		return map[string][]observed.Use{
			"gw":     {{FlowID: merged, Direction: observed.Output}},
			"exp":    {{FlowID: merged, Direction: observed.Input}},
			"viewer": {{Domain: "studio", FlowID: other, Direction: observed.Input}},
		}, nil
	}

	got, err := flowsInUse(context.Background(), c, "n1", ownPod("mxl-system"), scan)
	require.NoError(t, err)
	assert.Equal(t, map[mxlv1alpha1.FlowRef]bool{{Domain: "studio", ID: other}: true}, got)
}

// A domain other than the primary on mxlfs gets the placeholder and
// redundancy set handling the primary gets, for as long as it is
// tracked: the gateway lists placeholders and merges set outputs in
// every domain it opens. A domain left plain gets none.
func TestTrackerRunsMxlfsForATrackedDomainOnMxlfs(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	onMxlfs, plain := t.TempDir(), t.TempDir()
	watched := map[string]*flowpublisher.Publisher{}
	type run struct {
		ctx context.Context
		dir string
		fp  *flowpublisher.Publisher
	}
	var runs []run
	waited := 0
	tracking := domainTracking{
		Client: c,
		Node:   "n1",
		WatchFlows: func(_ context.Context, dir string, fp *flowpublisher.Publisher) (func(), error) {
			watched[dir] = fp
			return func() {}, nil
		},
		Mxlfs: &trackerMxlfs{
			IsMxlfs:  func(dir string) bool { return dir == onMxlfs },
			IsOutput: func(context.Context, string, string) (bool, error) { return true, nil },
			Producer: func(context.Context, int32) bool { return true },
			Run: func(ctx context.Context, dir string, fp *flowpublisher.Publisher) (func(), error) {
				runs = append(runs, run{ctx, dir, fp})
				return func() { <-ctx.Done(); waited++ }, nil
			},
		},
	}
	ctx := context.Background()

	tr, err := tracking.start(ctx, "studio", onMxlfs)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, onMxlfs, runs[0].dir)
	assert.Same(t, watched[onMxlfs], runs[0].fp, "placeholder changes go to the domain's own publisher")
	assert.Equal(t, "studio", runs[0].fp.Domain)
	assert.NotNil(t, runs[0].fp.IsOutput, "a set's output merged here is no location to publish")
	assert.NotNil(t, runs[0].fp.Producer, "a producer that takes over a mirror's copy here is the Origin")
	require.NoError(t, runs[0].ctx.Err())
	tr.Stop()
	assert.Error(t, runs[0].ctx.Err(), "stopping the tracker stops its mxlfs handling")
	assert.Equal(t, 1, waited, "and waits for it to end")

	tr, err = tracking.start(ctx, "local", plain)
	require.NoError(t, err)
	tr.Stop()
	assert.Len(t, runs, 1, "a plain domain has no placeholders to watch")
	assert.Nil(t, watched[plain].IsOutput)
	assert.Nil(t, watched[plain].Producer, "off mxlfs the gateway's locks are not told from a producer's")
}

type leases struct{ released []string }

func (l *leases) Renew(context.Context, string) error { return nil }

func (l *leases) Release(_ context.Context, key string) error {
	l.released = append(l.released, key)
	return nil
}

// A tracked domain whose mxlfs handling cannot start is not tracked:
// the manager retries it on the next sync, the flow watch already
// started ends, and the node gives up the leases of the flows the
// initial sync found, as a stopped tracker does, rather than leave them
// to run out unrenewed.
func TestTrackerFailsWhenMxlfsCannotStart(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	dir := t.TempDir()
	const id = "55555555-5555-4555-8555-555555555555"
	require.NoError(t, os.Mkdir(filepath.Join(dir, id+".mxl-flow"), 0o755))
	held := &leases{}
	var watchCtx context.Context
	tracking := domainTracking{
		Client: c,
		Node:   "n1",
		Lease:  held,
		WatchFlows: func(ctx context.Context, _ string, _ *flowpublisher.Publisher) (func(), error) {
			watchCtx = ctx
			return func() {}, nil
		},
		Mxlfs: &trackerMxlfs{
			IsMxlfs:  func(string) bool { return true },
			IsOutput: func(context.Context, string, string) (bool, error) { return false, nil },
			Run: func(context.Context, string, *flowpublisher.Publisher) (func(), error) {
				return nil, errors.New("no marker directory")
			},
		},
	}

	_, err := tracking.start(context.Background(), "studio", dir)
	require.Error(t, err)
	assert.Error(t, watchCtx.Err())
	assert.Equal(t, []string{mxlv1alpha1.FlowRef{Domain: "studio", ID: id}.Name()}, held.released)
}

// Every watch of a domain on mxlfs is set up before runMxlfs returns. On
// a directory that is no mxlfs one of them cannot be, so runMxlfs fails,
// the tracker with it, and the manager retries on its next sync; nothing
// of what it set up is left running.
func TestRunMxlfsFailsOnADirectoryThatIsNoMxlfs(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	dir := t.TempDir()

	wait, err := runMxlfs(ctx, dir, &flowpublisher.Publisher{Client: c, DomainPath: dir}, nil, nil, nil, nil, nil)
	require.Error(t, err)
	assert.Nil(t, wait)
}

// numaHost writes a sysfs RDMA class and online list: two nodes unless
// one is set, and each device on the node given.
func numaHost(t *testing.T, oneNode bool, devices map[string]string) (class, online string) {
	t.Helper()
	root := t.TempDir()
	class = filepath.Join(root, "infiniband")
	require.NoError(t, os.MkdirAll(class, 0o755))
	for dev, n := range devices {
		dir := filepath.Join(class, dev, "device")
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "numa_node"), []byte(n+"\n"), 0o644))
	}
	list := "0-1\n"
	if oneNode {
		list = "0\n"
	}
	online = filepath.Join(root, "online")
	require.NoError(t, os.WriteFile(online, []byte(list), 0o644))
	return class, online
}

// What each mode mounts with and whether the release loop runs. Node
// mode with auto resolves exactly as the numa_node= auto it replaces.
func TestNumaPlacementPerMode(t *testing.T) {
	agree := map[string]string{"mlx5_0": "1", "mlx5_1": "1"}
	mixed := map[string]string{"mlx5_0": "0", "mlx5_1": "1"}
	for _, tc := range []struct {
		name          string
		mode, node    string
		flowDefault   string
		oneNode       bool
		devices       map[string]string
		wantNuma      string
		wantNIC       int32
		wantUnresolve bool
		wantFlowWarn  bool
	}{
		{name: "off", mode: config.NumaOff, node: "auto", devices: agree, wantNIC: -1},
		{name: "node auto", mode: config.NumaNode, node: "auto", devices: agree, wantNuma: "1", wantNIC: -1},
		{name: "node auto on one node", mode: config.NumaNode, node: "auto", oneNode: true,
			devices: map[string]string{"mlx5_0": "-1"}, wantNIC: -1},
		{name: "node auto, devices disagree", mode: config.NumaNode, node: "auto", devices: mixed, wantNIC: -1, wantUnresolve: true},
		{name: "node 0", mode: config.NumaNode, node: "0", devices: agree, wantNuma: "0", wantNIC: -1},
		{name: "flow nic", mode: config.NumaFlow, flowDefault: "nic", devices: agree, wantNuma: "1", wantNIC: 1},
		{name: "flow local", mode: config.NumaFlow, flowDefault: "local", devices: agree, wantNIC: 1},
		{name: "flow nic on one node", mode: config.NumaFlow, flowDefault: "nic", oneNode: true, wantNIC: 0},
		{name: "flow, devices disagree", mode: config.NumaFlow, flowDefault: "nic", devices: mixed, wantNIC: -1, wantFlowWarn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			class, online := numaHost(t, tc.oneNode, tc.devices)
			var unresolved, flowWarn bool
			cfg := &config.Config{MxlfsNumaMode: tc.mode, MxlfsNumaNodeDefault: tc.node, MxlfsNumaFlowDefault: tc.flowDefault}
			numa, nic := numaPlacementFrom(cfg, class, online,
				func(string, error) { unresolved = true }, func(string, error) { flowWarn = true })
			assert.Equal(t, tc.wantNuma, numa)
			assert.Equal(t, tc.wantNIC, nic)
			assert.Equal(t, tc.wantUnresolve, unresolved)
			assert.Equal(t, tc.wantFlowWarn, flowWarn)
			if tc.mode == config.NumaNode {
				old, _ := mxlfsmount.ResolveNumaNode(tc.node, class, online, nil)
				assert.Equal(t, old, numa, "node mode resolves as numa_node= %s did", tc.node)
			}
		})
	}
}

func TestDomainDirs(t *testing.T) {
	doms := intent.Domains{Root: "/run/mxl/domains", Primary: "domain", ByDir: map[string]string{
		"domain": "", "studio": "studio",
	}}
	assert.Equal(t, map[string]string{"": "/run/mxl/domain", "studio": "/run/mxl/domains/studio"},
		domainDirs("/run/mxl/domain", doms))
}

// The operator collects a mirror 30 s after its requestor went. A reader
// that opens the copy just after a sweep has to be seen before the next
// one, which may come too late.
func TestRunSweeps_OpenedCopyIsSweptBeforeTheNextPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		opens := make(chan struct{}, 1)
		start := time.Now()
		var sweeps, opened []time.Duration
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSweeps(ctx, 10*time.Second, opens, 200*time.Millisecond, time.Second,
				func() { sweeps = append(sweeps, time.Since(start)) },
				func() { opened = append(opened, time.Since(start)) })
		}()

		time.Sleep(10500 * time.Millisecond)
		opens <- struct{}{}
		time.Sleep(500 * time.Millisecond)
		opens <- struct{}{} // within a second of the last sweep: held back
		time.Sleep(100 * time.Millisecond)
		opens <- struct{}{} // the same burst: no sweep of its own
		time.Sleep(3900 * time.Millisecond)
		opens <- struct{}{} // a later open gets its own
		time.Sleep(6 * time.Second)
		cancel()
		<-done

		assert.Equal(t, []time.Duration{10 * time.Second, 20 * time.Second}, sweeps)
		assert.Equal(t, []time.Duration{10700 * time.Millisecond, 11700 * time.Millisecond, 15200 * time.Millisecond}, opened)
	})
}

// The reader of a domain other than the primary one is found under that
// domain's name, on the mirror named for it.
func TestReadersIn_NamedDomain(t *testing.T) {
	const id = "5fbec3b1-1b0f-417d-9059-8b94a47197ed"
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, mxlv1alpha1.AddToScheme(s))
	m := &mxlv1alpha1.MxlFlowMirror{ObjectMeta: metav1.ObjectMeta{
		Namespace: "p", Name: mxlv1alpha1.MirrorNameFor(mxlv1alpha1.FlowRef{Domain: "studio", ID: id}, "n1"),
		Labels: map[string]string{mxlv1alpha1.LabelCreatedByIntent: "n1"},
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "p", Name: "engine", UID: "u1"}, Spec: corev1.PodSpec{NodeName: "n1"}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(m, pod).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }).Build()
	d := &intent.Dispatcher{Client: c, NodeName: "n1"}
	require.NoError(t, d.HandOver(t.Context(), func() (map[string][]observed.Use, error) { return nil, nil }))
	require.NoError(t, c.Delete(t.Context(), m))
	scan := func() ([]observed.ProcUse, error) {
		return []observed.ProcUse{{PID: 7, Pod: "u1", Domain: "studio", FlowID: id, Direction: observed.Input, Ring: true}}, nil
	}

	got, err := readersIn("studio", d, scan)(t.Context(), []string{id})
	require.NoError(t, err)
	assert.Equal(t, map[string]int32{id: 7}, got)
	got, err = readersIn("", d, scan)(t.Context(), []string{id})
	require.NoError(t, err)
	assert.Empty(t, got)
}
