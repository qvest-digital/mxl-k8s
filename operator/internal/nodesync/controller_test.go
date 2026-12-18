package nodesync

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

func newScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(mxlv1alpha1.AddToScheme(s))
	return s
}

func newClient(objs ...client.Object) client.Client {
	return fake.NewClientBuilder().WithScheme(newScheme()).
		WithStatusSubresource(&mxlv1alpha1.MxlNode{}).
		WithObjects(objs...).Build()
}

var heartbeat = metav1.NewTime(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))

func node(name, uid string, labels map[string]string, ready corev1.ConditionStatus) *corev1.Node {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid), Labels: labels}}
	if ready != "" {
		n.Status.Conditions = []corev1.NodeCondition{{
			Type: corev1.NodeReady, Status: ready, Reason: "KubeletReady",
			Message: "kubelet is posting ready status", LastHeartbeatTime: heartbeat,
		}}
	}
	return n
}

func reconcile(t *testing.T, c client.Client, name string) {
	t.Helper()
	_, err := (&Reconciler{Client: c}).Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Name: name}})
	require.NoError(t, err)
}

func get(t *testing.T, c client.Client, name string) *mxlv1alpha1.MxlNode {
	t.Helper()
	var mn mxlv1alpha1.MxlNode
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name}, &mn))
	return &mn
}

func TestReconcile_CreatesMxlNodeOwnedByNode(t *testing.T) {
	c := newClient(node("n1", "uid-1", map[string]string{"zone": "a"}, corev1.ConditionTrue))
	reconcile(t, c, "n1")

	mn := get(t, c, "n1")
	assert.Equal(t, mxlv1alpha1.MxlNodeTypeNode, mn.Spec.Type)
	assert.Equal(t, map[string]string{"zone": "a"}, mn.Labels,
		"MxlDomain node selectors are matched against these labels")
	require.Len(t, mn.OwnerReferences, 1)
	ref := mn.OwnerReferences[0]
	assert.Equal(t, "Node", ref.Kind)
	assert.Equal(t, types.UID("uid-1"), ref.UID, "garbage collection deletes the MxlNode with this Node")
	require.NotNil(t, ref.BlockOwnerDeletion)
	assert.False(t, *ref.BlockOwnerDeletion)

	cond := meta.FindStatusCondition(mn.Status.Conditions, mxlv1alpha1.ConditionTypeNodeReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "KubeletReady", cond.Reason)
	require.NotNil(t, mn.Status.LastSeen)
	assert.True(t, mn.Status.LastSeen.Equal(&heartbeat))
}

func TestReconcile_FollowsTheNode(t *testing.T) {
	c := newClient(node("n1", "uid-1", map[string]string{"zone": "a"}, corev1.ConditionTrue))
	reconcile(t, c, "n1")

	// The Node is re-registered under the same name, relabelled and not ready.
	var n corev1.Node
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "n1"}, &n))
	require.NoError(t, c.Delete(context.Background(), &n))
	require.NoError(t, c.Create(context.Background(), node("n1", "uid-2", map[string]string{"zone": "b"}, corev1.ConditionFalse)))
	reconcile(t, c, "n1")

	mn := get(t, c, "n1")
	assert.Equal(t, map[string]string{"zone": "b"}, mn.Labels)
	require.Len(t, mn.OwnerReferences, 1)
	assert.Equal(t, types.UID("uid-2"), mn.OwnerReferences[0].UID,
		"a reference to the old UID would have the MxlNode collected under the live Node")
	cond := meta.FindStatusCondition(mn.Status.Conditions, mxlv1alpha1.ConditionTypeNodeReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
}

func TestReconcile_NodeWithoutReadyCondition(t *testing.T) {
	c := newClient(node("n1", "uid-1", nil, ""))
	reconcile(t, c, "n1")

	mn := get(t, c, "n1")
	cond := meta.FindStatusCondition(mn.Status.Conditions, mxlv1alpha1.ConditionTypeNodeReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionUnknown, cond.Status)
	assert.Nil(t, mn.Status.LastSeen)
}

func TestReconcile_RecreatesAnMxlNodeDeletedByHand(t *testing.T) {
	c := newClient(node("n1", "uid-1", nil, corev1.ConditionTrue))
	reconcile(t, c, "n1")
	require.NoError(t, c.Delete(context.Background(), get(t, c, "n1")))

	reconcile(t, c, "n1")
	get(t, c, "n1")
}

func TestReconcile_NoNodeNoMxlNode_WritesNothing(t *testing.T) {
	c := newClient()
	reconcile(t, c, "n1")

	var mn mxlv1alpha1.MxlNode
	err := c.Get(context.Background(), types.NamespacedName{Name: "n1"}, &mn)
	assert.True(t, apierrors.IsNotFound(err))
}

// Garbage collection reaches an MxlNode only through its owner
// reference. One without it (an orphaning delete of the Node, a restore,
// a hand-made one) would otherwise keep its node from ever departing.
func TestReconcile_DeletesATypeNodeMxlNodeWhoseNodeIsAbsent(t *testing.T) {
	c := newClient(&mxlv1alpha1.MxlNode{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Spec:       mxlv1alpha1.MxlNodeSpec{Type: mxlv1alpha1.MxlNodeTypeNode},
	})
	reconcile(t, c, "n1")

	var mn mxlv1alpha1.MxlNode
	err := c.Get(context.Background(), types.NamespacedName{Name: "n1"}, &mn)
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

// A node of another type has no Node to be absent.
func TestReconcile_KeepsAnMxlNodeOfAnotherTypeWithoutANode(t *testing.T) {
	c := newClient(&mxlv1alpha1.MxlNode{
		ObjectMeta: metav1.ObjectMeta{Name: "st-host"},
		Spec: mxlv1alpha1.MxlNodeSpec{
			Type:      mxlv1alpha1.MxlNodeTypeSatelliteHost,
			Satellite: &mxlv1alpha1.MxlNodeSatellite{},
		},
	})
	reconcile(t, c, "st-host")
	get(t, c, "st-host")
}

// A Node named like an MxlNode of another type has no MxlNode of its
// own. The other one stands for a node that exists, so it keeps its
// labels and status, and the Node is reported rather than silently
// left out of every domain.
func TestReconcile_LeavesAnotherTypeAloneAndReportsTheNode(t *testing.T) {
	other := &mxlv1alpha1.MxlNode{
		ObjectMeta: metav1.ObjectMeta{Name: "st-n1", Labels: map[string]string{"mine": "yes"}},
		Spec: mxlv1alpha1.MxlNodeSpec{
			Type:      mxlv1alpha1.MxlNodeTypeSatelliteHost,
			Satellite: &mxlv1alpha1.MxlNodeSatellite{},
		},
	}
	c := newClient(node("st-n1", "uid-1", map[string]string{"zone": "a"}, corev1.ConditionTrue), other)
	rec := record.NewFakeRecorder(4)
	_, err := (&Reconciler{Client: c, Recorder: rec}).Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Name: "st-n1"}})
	require.NoError(t, err)

	mn := get(t, c, "st-n1")
	assert.Equal(t, mxlv1alpha1.MxlNodeTypeSatelliteHost, mn.Spec.Type)
	assert.Equal(t, map[string]string{"mine": "yes"}, mn.Labels)
	assert.Empty(t, mn.OwnerReferences)
	assert.Empty(t, mn.Status.Conditions)
	require.Len(t, rec.Events, 1)
	assert.Equal(t, "Warning MxlNodeNameTaken MxlNode st-n1 has type SatelliteHost and there is a new Node of the same name, this is an invalid configuration", <-rec.Events)
}

// The MxlNode create event starts a pass that reads the MxlNode from the
// informer cache, which can still hold the object as it was before the
// previous pass wrote its status. The status write from that copy must
// not be refused as a conflict.
func TestReconcile_StatusFromAStaleMxlNodeIsNotAConflict(t *testing.T) {
	n := node("n1", "uid-1", nil, corev1.ConditionTrue)
	created := &mxlv1alpha1.MxlNode{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", OwnerReferences: []metav1.OwnerReference{ownerRef(n)}},
		Spec:       mxlv1alpha1.MxlNodeSpec{Type: mxlv1alpha1.MxlNodeTypeNode},
	}
	base := fake.NewClientBuilder().WithScheme(newScheme()).
		WithStatusSubresource(&mxlv1alpha1.MxlNode{}).WithObjects(n, created).Build()

	stale := get(t, base, "n1")
	// Someone writes the object after the copy the cache still holds.
	moved := stale.DeepCopy()
	moved.Annotations = map[string]string{"written": "after"}
	require.NoError(t, base.Update(context.Background(), moved))

	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if mn, ok := obj.(*mxlv1alpha1.MxlNode); ok {
				stale.DeepCopyInto(mn)
				return nil
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	reconcile(t, c, "n1")

	mn := get(t, base, "n1")
	cond := meta.FindStatusCondition(mn.Status.Conditions, mxlv1alpha1.ConditionTypeNodeReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
}
