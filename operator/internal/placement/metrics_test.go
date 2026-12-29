package placement

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// The port gauges show a port's capacity next to its plannable share,
// and the node's effective ceiling: its own where it sets one.
func TestStatusCollectorReportsPortCapacityAndCeiling(t *testing.T) {
	ctx := context.Background()
	a := capsObj("cap-a", iface("192.0.2.211", railA, 10*gbit), iface("192.0.2.212", railB, 10*gbit))
	b := capsObj("cap-b", iface("192.0.2.221", railA, 10*gbit), iface("192.0.2.222", railB, 10*gbit))
	b.Status.MaxUtilizationPercent = 50
	c := fake.NewClientBuilder().WithScheme(statusScheme()).WithObjects(a, b).Build()
	col := &StatusCollector{Reader: c, Log: logr.Discard(), Settings: defaults}

	got := collect(t, col)
	aPort := map[string]string{"node": "cap-a", "port": "192.0.2.211"}
	bPort := map[string]string{"node": "cap-b", "port": "192.0.2.221"}
	require.Equal(t, float64(10*gbit), metricValue(t, got, "mxl_operator_port_capacity_bits_per_second", aPort))
	require.Equal(t, float64(8*gbit), metricValue(t, got, "mxl_operator_port_plannable_bits_per_second", aPort))
	require.Equal(t, float64(5*gbit), metricValue(t, got, "mxl_operator_port_plannable_bits_per_second", bPort))
	require.InDelta(t, 0.8, metricValue(t, got, "mxl_operator_node_max_utilization_ratio", map[string]string{"node": "cap-a"}), 1e-9)
	require.InDelta(t, 0.5, metricValue(t, got, "mxl_operator_node_max_utilization_ratio", map[string]string{"node": "cap-b"}), 1e-9)

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), a))
	a.Status.Providers[0].Interfaces[0].CapacityBitsPerSecond = 0
	a.Status.Providers[0].Interfaces = a.Status.Providers[0].Interfaces[:1]
	require.NoError(t, c.Update(ctx, a))
	got = collect(t, col)
	for _, s := range got {
		switch s.labels["port"] {
		case "192.0.2.211":
			require.NotEqual(t, "mxl_operator_port_capacity_bits_per_second", s.name)
			require.NotEqual(t, "mxl_operator_port_plannable_bits_per_second", s.name)
		case "192.0.2.212":
			t.Fatalf("removed port still has a series: %v", s)
		}
	}
	require.Equal(t, 0.0, metricValue(t, got, "mxl_operator_port_committed_bits_per_second",
		map[string]string{"node": "cap-a", "port": "192.0.2.211", "direction": "egress"}))
}

type sample struct {
	name   string
	labels map[string]string
	value  float64
}

func collect(t *testing.T, c prometheus.Collector) []sample {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)
	var out []sample
	for _, f := range families {
		for _, m := range f.GetMetric() {
			s := sample{name: f.GetName(), labels: map[string]string{}}
			for _, l := range m.GetLabel() {
				s.labels[l.GetName()] = l.GetValue()
			}
			switch {
			case m.GetGauge() != nil:
				s.value = m.GetGauge().GetValue()
			case m.GetCounter() != nil:
				s.value = m.GetCounter().GetValue()
			}
			out = append(out, s)
		}
	}
	return out
}

func statusScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(mxlv1alpha1.AddToScheme(s))
	return s
}

func placedCond(reason string) []metav1.Condition {
	return []metav1.Condition{{Type: mxlv1alpha1.ConditionTypePlaced, Status: metav1.ConditionTrue, Reason: reason,
		LastTransitionTime: metav1.Now()}}
}

func TestStatusCollectorTracksCommittedPlacements(t *testing.T) {
	ctx := context.Background()
	src := capsObj("src", mxlv1alpha1.MxlFabricInterface{Address: "192.0.2.1", Device: "eth1"})
	tgt := capsObj("tgt", iface("198.51.100.1", railA, 25*gbit, "host-ingress"))
	tgt.Status.Budgets = []mxlv1alpha1.MxlFabricBudget{{
		Name: "host-ingress", Scope: mxlv1alpha1.FabricBudgetHost, Mode: mxlv1alpha1.FabricBudgetIngress,
		CapacityBitsPerSecond: 20 * gbit,
	}}
	m := mirrorCreatedAt(1, time.Now())
	m.Finalizers = []string{"test.example/hold"}
	c := fake.NewClientBuilder().WithScheme(statusScheme()).WithStatusSubresource(m).WithObjects(src, tgt, m).Build()
	col := &StatusCollector{Reader: c, Log: logr.Discard(), Settings: defaults}

	checkLoad := func(bitsPerSecond int64, mirrors int) {
		t.Helper()
		got := collect(t, col)
		for _, labels := range []map[string]string{
			{"node": "src", "port": "eth1", "direction": "egress"},
			{"node": "tgt", "port": "198.51.100.1", "direction": "ingress"},
		} {
			require.Equal(t, float64(bitsPerSecond), metricValue(t, got, "mxl_operator_port_committed_bits_per_second", labels))
			require.Equal(t, float64(mirrors), metricValue(t, got, "mxl_operator_port_mirrors", labels))
		}
		require.Equal(t, float64(bitsPerSecond), metricValue(t, got, "mxl_operator_budget_committed_bits_per_second",
			map[string]string{"node": "tgt", "budget": "host-ingress", "direction": "ingress"}))
	}

	checkLoad(0, 0)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(m), m))
	p := place("192.0.2.1", "198.51.100.1")
	m.Spec.Placement = &p
	require.NoError(t, c.Update(ctx, m))
	m.Status.DemandBitsPerSecond = gbit
	require.NoError(t, c.Status().Update(ctx, m))
	checkLoad(gbit, 1)

	other := mirrorCreatedAt(2, time.Now())
	other.Spec.Placement = &p
	require.NoError(t, c.Create(ctx, other))
	other.Status.DemandBitsPerSecond = 2 * gbit
	require.NoError(t, c.Status().Update(ctx, other))
	checkLoad(3*gbit, 2)

	m.Status.DemandBitsPerSecond = 4 * gbit
	require.NoError(t, c.Status().Update(ctx, m))
	checkLoad(6*gbit, 2)

	require.NoError(t, c.Delete(ctx, m))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(m), m))
	require.False(t, m.DeletionTimestamp.IsZero())
	checkLoad(2*gbit, 1)
	require.NoError(t, c.Delete(ctx, other))
	checkLoad(0, 0)

	got := collect(t, col)
	labels := map[string]string{"node": "tgt", "budget": "host-ingress", "scope": "host", "mode": "ingress"}
	require.Equal(t, float64(20*gbit), metricValue(t, got, "mxl_operator_budget_capacity_bits_per_second", labels))
	require.Equal(t, float64(16*gbit), metricValue(t, got, "mxl_operator_budget_plannable_bits_per_second", labels))
	require.Equal(t, 0.0, metricValue(t, got, "mxl_operator_budget_committed_bits_per_second",
		map[string]string{"node": "tgt", "budget": "host-ingress", "direction": "egress"}))

	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(tgt), tgt))
	tgt.Status.Budgets = nil
	require.NoError(t, c.Update(ctx, tgt))
	for _, s := range collect(t, col) {
		require.NotEqual(t, "host-ingress", s.labels["budget"], "removed budget still has a series")
	}
}

func metricValue(t *testing.T, samples []sample, name string, labels map[string]string) float64 {
	t.Helper()
	for _, s := range samples {
		if s.name != name {
			continue
		}
		match := true
		for k, v := range labels {
			match = match && s.labels[k] == v
		}
		if match {
			return s.value
		}
	}
	t.Fatalf("no %s with %v in %v", name, labels, samples)
	return 0
}

func TestStatusCollectorReportsSettingsMirrorsAndSets(t *testing.T) {
	src := capsObj("src", mxlv1alpha1.MxlFabricInterface{Address: "192.0.2.1", Device: "eth1"},
		mxlv1alpha1.MxlFabricInterface{Address: "2001:db8::1", Device: "eth1"})
	tgt := capsObj("tgt", mxlv1alpha1.MxlFabricInterface{Address: "198.51.100.1"})
	placed := &mxlv1alpha1.MxlFlowMirror{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "m1"},
		Spec: mxlv1alpha1.MxlFlowMirrorSpec{FlowID: flowID(1), SourceNode: "src", TargetNode: "tgt", Provider: tcp,
			Placement: &mxlv1alpha1.MxlFlowMirrorPlacement{SourceInterface: "2001:db8::1", TargetInterface: "198.51.100.1"}},
		Status: mxlv1alpha1.MxlFlowMirrorStatus{Phase: mxlv1alpha1.MxlFlowMirrorReady, DemandBitsPerSecond: 3 * gbit,
			Conditions: placedCond(mxlv1alpha1.ReasonOvercommitted)}}
	waiting := &mxlv1alpha1.MxlFlowMirror{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "m2"},
		Spec: mxlv1alpha1.MxlFlowMirrorSpec{FlowID: flowID(2), SourceNode: "src", TargetNode: "tgt", Provider: tcp}}
	set := &mxlv1alpha1.MxlFlowRedundancySet{ObjectMeta: metav1.ObjectMeta{Name: "set"},
		Status: mxlv1alpha1.MxlFlowRedundancySetStatus{Conditions: []metav1.Condition{{Type: mxlv1alpha1.ConditionTypePathsDisjoint,
			Status: metav1.ConditionFalse, Reason: mxlv1alpha1.ReasonSharedTargetInterface, LastTransitionTime: metav1.Now()}}}}
	c := fake.NewClientBuilder().WithScheme(statusScheme()).WithObjects(src, tgt, placed, waiting, set).Build()

	elected := make(chan struct{})
	col := &StatusCollector{Reader: c, Elected: elected, Log: logr.Discard(), Settings: defaults,
		OverheadPercent: 5, ProvisionalDemand: 2 * gbit, DemandWait: 5 * time.Second, RedundancySets: true}
	require.Empty(t, collect(t, col), "a replica that is not the leader reports nothing")

	close(elected)
	got := collect(t, col)
	require.InDelta(t, 0.8, metricValue(t, got, "mxl_operator_placement_max_utilization_ratio", nil), 1e-9)
	require.InDelta(t, 0.05, metricValue(t, got, "mxl_operator_placement_protocol_overhead_ratio", nil), 1e-9)
	require.Equal(t, float64(2*gbit), metricValue(t, got, "mxl_operator_placement_provisional_demand_bits_per_second", nil))
	require.Equal(t, 5.0, metricValue(t, got, "mxl_operator_placement_demand_wait_seconds", nil))
	require.Equal(t, 1.0, metricValue(t, got, "mxl_operator_placement_policy_info", map[string]string{"overcommit": "place", "pairing": "prefer-same-subnet"}))

	require.Equal(t, 1.0, metricValue(t, got, "mxl_operator_mirrors", map[string]string{"phase": "Ready", "placement": "Overcommitted"}))
	require.Equal(t, 1.0, metricValue(t, got, "mxl_operator_mirrors", map[string]string{"phase": "None", "placement": "None"}))
	require.Equal(t, float64(3*gbit), metricValue(t, got, "mxl_operator_mirror_demand_bits_per_second", map[string]string{"mirror": "m1"}))
	// The source port is the device both addresses share, the target
	// port the address its node names no device for.
	require.Equal(t, 1.0, metricValue(t, got, "mxl_operator_mirror_placement_info", map[string]string{
		"mirror": "m1", "source_port": "eth1", "target_port": "198.51.100.1", "placement": "Overcommitted", "phase": "Ready"}))
	require.Equal(t, 1.0, metricValue(t, got, "mxl_operator_mirror_placement_info", map[string]string{
		"mirror": "m2", "source_port": "", "target_port": "", "placement": "None"}))
	require.Equal(t, 0.0, metricValue(t, got, "mxl_operator_redundancyset_paths_disjoint", map[string]string{
		"redundancyset": "set", "reason": "SharedTargetInterface"}))
	for _, s := range got {
		require.False(t, s.name == "mxl_operator_mirror_demand_bits_per_second" && s.labels["mirror"] == "m2",
			"a mirror charged nothing yet has no demand series")
	}
}

// A failed list reports no mirror series at all, rather than counts of
// zero that read as no mirrors.
func TestStatusCollectorOmitsMirrorLoadsWhenTheCacheFails(t *testing.T) {
	caps := capsObj("src", iface("192.0.2.1", railA, 10*gbit))
	c := fake.NewClientBuilder().WithScheme(statusScheme()).WithObjects(caps).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*mxlv1alpha1.MxlFlowMirrorList); ok {
				return errors.New("cache not synced")
			}
			return cl.List(ctx, list, opts...)
		}}).Build()
	col := &StatusCollector{Reader: c, Log: logr.Discard(), Settings: defaults}
	for _, s := range collect(t, col) {
		require.False(t, strings.HasPrefix(s.name, "mxl_operator_mirror"), "unexpected %s", s.name)
		require.False(t, strings.HasPrefix(s.name, "mxl_operator_port"), "unexpected %s", s.name)
	}
}
