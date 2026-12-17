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
// rules of another.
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

	require.NoError(t, env.Client.Create(ctx, obj("n1", map[string]any{"type": "Node"})))

	err = env.Client.Create(ctx, obj("n2", map[string]any{"type": "Elsewhere"}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "spec.type")

	err = env.Client.Create(ctx, obj("n3", map[string]any{}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "spec.type")

	// With one type in the enum any change of it fails the enum first,
	// and the API server then skips the CEL rules, so the immutability
	// rule is checked on the served schema until a second type exists.
	crd := &unstructured.Unstructured{}
	crd.SetAPIVersion("apiextensions.k8s.io/v1")
	crd.SetKind("CustomResourceDefinition")
	require.NoError(t, env.Client.Get(ctx, client.ObjectKey{Name: "mxlnodes.mxl.qvest-digital.com"}, crd))
	versions, _, err := unstructured.NestedSlice(crd.Object, "spec", "versions")
	require.NoError(t, err)
	require.Len(t, versions, 1)
	rules, _, err := unstructured.NestedSlice(versions[0].(map[string]any),
		"schema", "openAPIV3Schema", "properties", "spec", "properties", "type", "x-kubernetes-validations")
	require.NoError(t, err)
	require.Len(t, rules, 1)
	assert.Equal(t, "self == oldSelf", rules[0].(map[string]any)["rule"])
}
