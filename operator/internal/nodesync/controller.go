// Package nodesync keeps an MxlNode of type Node for every Kubernetes
// Node, so the rest of mxl-k8s reads nodes through one kind whatever
// they stand for.
package nodesync

import (
	"context"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// Reconciler creates the MxlNode of a Node, owned by it, and copies the
// Node's labels and Ready condition onto it. A node departs when its
// MxlNode is deleted. Garbage collection does that with the Node, and
// the reconciler does it for an MxlNode of type Node that outlives its
// Node, which garbage collection never reaches once the owner
// reference is gone (an orphaning delete, a restore, a hand-made one).
type Reconciler struct {
	client.Client

	// Recorder reports a Node whose MxlNode name is taken by another
	// type. Nil records nothing.
	Recorder record.EventRecorder
}

// ReasonMxlNodeNameTaken is the event reason recorded on a Node whose
// name an MxlNode of another type already carries.
const ReasonMxlNodeNameTaken = "MxlNodeNameTaken"

// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlnodes,verbs=create;delete;get;list;patch;update;watch
// +kubebuilder:rbac:groups=mxl.qvest-digital.com,resources=mxlnodes/status,verbs=get;patch;update

// Reconcile brings the MxlNode named like the request in step with its
// Node.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx).WithValues("node", req.Name)

	var node corev1.Node
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.deleteOrphan(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}
	if node.DeletionTimestamp != nil {
		return ctrl.Result{}, nil
	}

	var mn mxlv1alpha1.MxlNode
	err := r.Get(ctx, req.NamespacedName, &mn)
	switch {
	case apierrors.IsNotFound(err):
		mn = mxlv1alpha1.MxlNode{
			ObjectMeta: metav1.ObjectMeta{
				Name:            node.Name,
				Labels:          maps.Clone(node.Labels),
				OwnerReferences: []metav1.OwnerReference{ownerRef(&node)},
			},
			Spec: mxlv1alpha1.MxlNodeSpec{Type: mxlv1alpha1.MxlNodeTypeNode},
		}
		if err := r.Create(ctx, &mn); err != nil {
			return ctrl.Result{}, fmt.Errorf("create MxlNode: %w", err)
		}
		l.Info("created MxlNode for a Node")
	case err != nil:
		return ctrl.Result{}, fmt.Errorf("get MxlNode: %w", err)
	case mn.Spec.Type != mxlv1alpha1.MxlNodeTypeNode:
		// Names are one namespace across all types, so the Node cannot
		// have an MxlNode of its own. The other one stays as it is: it
		// stands for a node that exists, which must not depart, and
		// overwriting it would carry the Node's labels and Ready into
		// it.
		l.Info("MxlNode of the Node's name has another type; leaving it alone", "type", mn.Spec.Type)
		if r.Recorder != nil {
			r.Recorder.Eventf(&node, corev1.EventTypeWarning, ReasonMxlNodeNameTaken,
				"MxlNode %s has type %s, so mxl-k8s cannot represent this Node", mn.Name, mn.Spec.Type)
		}
		return ctrl.Result{}, nil
	case mn.DeletionTimestamp != nil:
		// Its deletion event brings the Node back here once it is gone.
		return ctrl.Result{}, nil
	default:
		if err := r.syncMeta(ctx, &mn, &node); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, r.syncStatus(ctx, &mn, &node)
}

// deleteOrphan deletes the MxlNode of a Node that does not exist, when
// it is one of type Node. Other types stand for nodes that have no Node
// to be absent. The UID precondition keeps a Node that re-registers
// between the read and the delete from losing the MxlNode written for
// it.
func (r *Reconciler) deleteOrphan(ctx context.Context, key types.NamespacedName) error {
	var mn mxlv1alpha1.MxlNode
	if err := r.Get(ctx, key, &mn); err != nil {
		return client.IgnoreNotFound(err)
	}
	if mn.Spec.Type != mxlv1alpha1.MxlNodeTypeNode || mn.DeletionTimestamp != nil {
		return nil
	}
	if err := r.Delete(ctx, &mn, client.Preconditions{UID: &mn.UID}); err != nil {
		return client.IgnoreNotFound(err)
	}
	log.FromContext(ctx).Info("deleted an MxlNode whose Node does not exist", "node", key.Name)
	return nil
}

// syncMeta copies the Node's labels, which MxlDomain node selectors are
// matched against, and points the owner reference at the live Node: a
// Node re-registered under the same name carries a new UID.
func (r *Reconciler) syncMeta(ctx context.Context, mn *mxlv1alpha1.MxlNode, node *corev1.Node) error {
	want := []metav1.OwnerReference{ownerRef(node)}
	if maps.Equal(mn.Labels, node.Labels) && ownerRefsEqual(mn.OwnerReferences, want) {
		return nil
	}
	patch := client.MergeFrom(mn.DeepCopy())
	mn.Labels = maps.Clone(node.Labels)
	mn.OwnerReferences = want
	if err := r.Patch(ctx, mn, patch); err != nil {
		return fmt.Errorf("patch MxlNode: %w", err)
	}
	return nil
}

// syncStatus copies the Node's Ready condition and its heartbeat. The
// status is patched rather than updated: this pass can start from a
// cached MxlNode that predates the previous pass's write, as it does
// right after the MxlNode is created, and an update from that copy is
// refused as a conflict. The operator is the only writer of the status,
// so there is nothing for a resourceVersion to protect.
func (r *Reconciler) syncStatus(ctx context.Context, mn *mxlv1alpha1.MxlNode, node *corev1.Node) error {
	orig := mn.DeepCopy()
	before := mn.Status.DeepCopy()
	cond := metav1.Condition{
		Type:               mxlv1alpha1.ConditionTypeNodeReady,
		Status:             metav1.ConditionUnknown,
		Reason:             "NotReported",
		Message:            "the Node reports no Ready condition",
		ObservedGeneration: mn.Generation,
	}
	mn.Status.LastSeen = nil
	for _, c := range node.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		cond.Status = metav1.ConditionStatus(c.Status)
		cond.Reason, cond.Message = c.Reason, c.Message
		if cond.Reason == "" {
			cond.Reason = "NoReason"
		}
		if !c.LastHeartbeatTime.IsZero() {
			mn.Status.LastSeen = ptr.To(c.LastHeartbeatTime)
		}
		break
	}
	meta.SetStatusCondition(&mn.Status.Conditions, cond)
	if statusEqual(before, &mn.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, mn, client.MergeFrom(orig)); err != nil {
		return fmt.Errorf("patch MxlNode status: %w", err)
	}
	return nil
}

func ownerRef(node *corev1.Node) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: corev1.SchemeGroupVersion.String(),
		Kind:       "Node",
		Name:       node.Name,
		UID:        node.UID,
		Controller: ptr.To(true),
		// The operator must not hold a Node in Terminating.
		BlockOwnerDeletion: ptr.To(false),
	}
}

func ownerRefsEqual(a, b []metav1.OwnerReference) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].APIVersion != b[i].APIVersion || a[i].Kind != b[i].Kind ||
			a[i].Name != b[i].Name || a[i].UID != b[i].UID ||
			!ptr.Equal(a[i].Controller, b[i].Controller) ||
			!ptr.Equal(a[i].BlockOwnerDeletion, b[i].BlockOwnerDeletion) {
			return false
		}
	}
	return true
}

func statusEqual(a, b *mxlv1alpha1.MxlNodeStatus) bool {
	if (a.LastSeen == nil) != (b.LastSeen == nil) || (a.LastSeen != nil && !a.LastSeen.Equal(b.LastSeen)) {
		return false
	}
	if len(a.Conditions) != len(b.Conditions) {
		return false
	}
	for i := range a.Conditions {
		x, y := a.Conditions[i], b.Conditions[i]
		if x.Type != y.Type || x.Status != y.Status || x.Reason != y.Reason ||
			x.Message != y.Message || x.ObservedGeneration != y.ObservedGeneration {
			return false
		}
	}
	return true
}

// SetupWithManager registers the reconciler. An MxlNode shares its
// Node's name, so its own events enqueue the Node: one deleted by hand
// is created again.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Node{}).
		Watches(&mxlv1alpha1.MxlNode{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, obj client.Object) []ctrl.Request {
				return []ctrl.Request{{NamespacedName: types.NamespacedName{Name: obj.GetName()}}}
			})).
		Named("mxlnode").
		Complete(r)
}
