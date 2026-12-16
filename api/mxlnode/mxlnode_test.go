package mxlnode

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, mxlv1alpha1.AddToScheme(s))
	return s
}

func mxlNode(name string, labels map[string]string) *mxlv1alpha1.MxlNode {
	return &mxlv1alpha1.MxlNode{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("mxln-" + name), Labels: labels},
		Spec:       mxlv1alpha1.MxlNodeSpec{Type: mxlv1alpha1.MxlNodeTypeNode},
	}
}

func node(name string, labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("node-" + name), Labels: labels}}
}

func reader(t *testing.T, objs ...client.Object) client.Reader {
	return fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).Build()
}

// noMxlNodeKind answers every MxlNode read as an API server without the
// CRD does.
func noMxlNodeKind(t *testing.T, objs ...client.Object) client.Reader {
	return fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*mxlv1alpha1.MxlNode); ok {
					return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: mxlv1alpha1.GroupVersion.Group, Kind: "MxlNode"}}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()
}

func TestGone(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name string
		r    client.Reader
		node string
		want bool
	}{
		{"MxlNode and Node", reader(t, mxlNode("n1", nil), node("n1", nil)), "n1", false},
		// A satellite has no Node.
		{"MxlNode alone", reader(t, mxlNode("n1", nil)), "n1", false},
		// The operator has not written it yet: an upgrade must not read
		// every node as departed.
		{"Node alone", reader(t, node("n1", nil)), "n1", false},
		{"neither", reader(t, mxlNode("n2", nil), node("n2", nil)), "n1", true},
		{"MxlNode not served, Node present", noMxlNodeKind(t, node("n1", nil)), "n1", false},
		{"MxlNode not served, no Node", noMxlNodeKind(t), "n1", true},
		{"empty name", reader(t), "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Gone(ctx, tt.r, tt.node)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestGone_ErrorIsNotDeparture(t *testing.T) {
	boom := errors.New("apiserver unavailable")
	r := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return boom
			},
		}).Build()
	gone, err := Gone(context.Background(), r, "n1")
	require.ErrorIs(t, err, boom)
	assert.False(t, gone)
}

func TestLabels(t *testing.T) {
	ctx := context.Background()

	got, err := Labels(ctx, reader(t, mxlNode("n1", map[string]string{"from": "mxlnode"}),
		node("n1", map[string]string{"from": "node"})), "n1")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"from": "mxlnode"}, got, "the MxlNode wins over the Node")

	got, err = Labels(ctx, reader(t, node("n1", map[string]string{"from": "node"})), "n1")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"from": "node"}, got)

	_, err = Labels(ctx, reader(t), "n1")
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestOwnerReference(t *testing.T) {
	ctx := context.Background()

	ref, err := OwnerReference(ctx, reader(t, mxlNode("n1", nil), node("n1", nil)), "n1")
	require.NoError(t, err)
	assert.Equal(t, "mxl.qvest-digital.com/v1alpha1", ref.APIVersion)
	assert.Equal(t, "MxlNode", ref.Kind)
	assert.Equal(t, types.UID("mxln-n1"), ref.UID)
	require.NotNil(t, ref.BlockOwnerDeletion)
	assert.False(t, *ref.BlockOwnerDeletion)

	ref, err = OwnerReference(ctx, reader(t, node("n1", nil)), "n1")
	require.NoError(t, err)
	assert.Equal(t, "v1", ref.APIVersion)
	assert.Equal(t, "Node", ref.Kind)
	assert.Equal(t, types.UID("node-n1"), ref.UID)

	_, err = OwnerReference(ctx, reader(t), "n1")
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}
