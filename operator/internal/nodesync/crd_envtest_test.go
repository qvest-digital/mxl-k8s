package nodesync

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/qvest-digital/mxl-k8s/operator/internal/testutil"
)

// spec.type decides who may write an MxlNode and what its name has to
// look like, so a change of type would carry one kind of node into the
// rules of another. The satellite fields belong to the satellite types:
// a Node has no satellite to describe, and the cluster link and its
// enrolment credentials only make sense for the role that uses them.
func TestMxlNodeSchema(t *testing.T) {
	env, err := testutil.Start()
	if err != nil {
		t.Skipf("envtest unavailable: %v", err)
	}
	t.Cleanup(env.Stop)
	ctx := context.Background()

	obj := func(name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "mxl.qvest-digital.com/v1alpha1",
			"kind":       "MxlNode",
			"metadata":   map[string]any{"name": name},
			"spec":       spec,
		}}
	}
	pin := "sha256:" + "3f1c000000000000000000000000000000000000000000000000000000000000"
	follower := map[string]any{
		"role":           "Follower",
		"tokenSecretRef": map[string]any{"namespace": "kube-system", "name": "st-a-enrol", "key": "token"},
		"caPin":          pin,
	}

	for _, tc := range []struct {
		name, node string
		spec       map[string]any
		refusedOn  string
	}{
		{name: "Node", node: "n1", spec: map[string]any{"type": "Node"}},
		{name: "unknown type", node: "n2", spec: map[string]any{"type": "Elsewhere"}, refusedOn: "spec.type"},
		{name: "no type", node: "n3", spec: map[string]any{}, refusedOn: "spec.type"},
		{name: "Node with satellite", node: "n4",
			spec:      map[string]any{"type": "Node", "satellite": map[string]any{}},
			refusedOn: "satellite is required for the satellite types and refused for type Node"},

		{name: "SatelliteHost", node: "st-host",
			spec: map[string]any{"type": "SatelliteHost", "satellite": map[string]any{"providers": []any{"tcp", "efa"}}}},
		{name: "SatelliteHost without satellite", node: "st-host-2",
			spec:      map[string]any{"type": "SatelliteHost"},
			refusedOn: "satellite is required for the satellite types and refused for type Node"},
		{name: "SatelliteHost without the name prefix", node: "host",
			spec:      map[string]any{"type": "SatelliteHost", "satellite": map[string]any{}},
			refusedOn: "the name of a satellite type starts with st-"},
		{name: "SatelliteHost with a cluster", node: "st-host-3",
			spec: map[string]any{"type": "SatelliteHost", "satellite": map[string]any{
				"cluster": map[string]any{"role": "Leader"}}},
			refusedOn: "satellite.cluster is required for type SatelliteCluster"},
		{name: "a provider that cannot reach another host", node: "st-host-4",
			spec:      map[string]any{"type": "SatelliteHost", "satellite": map[string]any{"providers": []any{"shm"}}},
			refusedOn: "providers admits tcp, verbs and efa"},

		{name: "SatelliteCluster as leader", node: "st-leader-side",
			spec: map[string]any{"type": "SatelliteCluster", "satellite": map[string]any{
				"cluster": map[string]any{"role": "Leader"}}}},
		{name: "SatelliteCluster as follower", node: "st-follower-side",
			spec: map[string]any{"type": "SatelliteCluster", "satellite": map[string]any{"cluster": follower}}},
		{name: "SatelliteCluster without a cluster", node: "st-cluster-2",
			spec:      map[string]any{"type": "SatelliteCluster", "satellite": map[string]any{}},
			refusedOn: "satellite.cluster is required for type SatelliteCluster"},
		{name: "leader with the follower's credentials", node: "st-cluster-3",
			spec: map[string]any{"type": "SatelliteCluster", "satellite": map[string]any{
				"cluster": map[string]any{"role": "Leader", "caPin": pin}}},
			refusedOn: "tokenSecretRef and caPin are only for role Follower"},
		{name: "a pin that is no sha256 hash", node: "st-cluster-4",
			spec: map[string]any{"type": "SatelliteCluster", "satellite": map[string]any{
				"cluster": map[string]any{"role": "Follower", "caPin": "3f1c"}}},
			refusedOn: "caPin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := env.Client.Create(ctx, obj(tc.node, tc.spec))
			if tc.refusedOn == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.refusedOn)
		})
	}

	t.Run("type is immutable", func(t *testing.T) {
		mn := &unstructured.Unstructured{}
		mn.SetAPIVersion("mxl.qvest-digital.com/v1alpha1")
		mn.SetKind("MxlNode")
		require.NoError(t, env.Client.Get(ctx, client.ObjectKey{Name: "st-host"}, mn))
		require.NoError(t, unstructured.SetNestedField(mn.Object, "SatelliteCluster", "spec", "type"))
		require.NoError(t, unstructured.SetNestedMap(mn.Object, map[string]any{"role": "Leader"}, "spec", "satellite", "cluster"))
		err := env.Client.Update(ctx, mn)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "type is immutable")
	})
}
