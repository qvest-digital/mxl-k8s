// Package mxlnode reads nodes the way every mxl-k8s component has to
// agree on: through the MxlNode, and through the Kubernetes Node of the
// same name while no MxlNode exists for it.
//
// The fallback covers the window in which the operator has not written
// a Node's MxlNode yet, such as an upgrade or a freshly joined Node. A
// node with neither has departed.
package mxlnode

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mxlv1alpha1 "github.com/qvest-digital/mxl-k8s/api/v1alpha1"
)

// Gone reports whether name has departed: neither an MxlNode nor a
// Node of that name exists. An empty name reports false, since an
// object naming no node is malformed rather than orphaned.
func Gone(ctx context.Context, r client.Reader, name string) (bool, error) {
	if name == "" {
		return false, nil
	}
	obj, err := get(ctx, r, name)
	if err != nil {
		return false, err
	}
	return obj == nil, nil
}

// Labels returns the labels of the named node.
func Labels(ctx context.Context, r client.Reader, name string) (map[string]string, error) {
	obj, err := get(ctx, r, name)
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, notFound(name)
	}
	return obj.GetLabels(), nil
}

// OwnerReference returns a reference to the named node for an object
// that is to be collected with it. The UID comes from the live object,
// because garbage collection deletes a dependent whose owner UID
// matches nothing. The reference never blocks the owner's deletion.
func OwnerReference(ctx context.Context, r client.Reader, name string) (metav1.OwnerReference, error) {
	obj, err := get(ctx, r, name)
	if err != nil {
		return metav1.OwnerReference{}, err
	}
	if obj == nil {
		return metav1.OwnerReference{}, notFound(name)
	}
	ref := metav1.OwnerReference{
		APIVersion:         mxlv1alpha1.GroupVersion.String(),
		Kind:               "MxlNode",
		Name:               obj.GetName(),
		UID:                obj.GetUID(),
		BlockOwnerDeletion: ptr.To(false),
	}
	if _, ok := obj.(*corev1.Node); ok {
		ref.APIVersion, ref.Kind = corev1.SchemeGroupVersion.String(), "Node"
	}
	return ref, nil
}

// get returns the MxlNode of name, else its Node, else nil. An API
// server that does not serve MxlNode yet reads as no MxlNode.
func get(ctx context.Context, r client.Reader, name string) (client.Object, error) {
	key := types.NamespacedName{Name: name}
	var mn mxlv1alpha1.MxlNode
	err := r.Get(ctx, key, &mn)
	switch {
	case err == nil:
		return &mn, nil
	case !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err):
		return nil, fmt.Errorf("get MxlNode %s: %w", name, err)
	}
	var node corev1.Node
	err = r.Get(ctx, key, &node)
	switch {
	case err == nil:
		return &node, nil
	case apierrors.IsNotFound(err):
		return nil, nil
	default:
		return nil, fmt.Errorf("get Node %s: %w", name, err)
	}
}

func notFound(name string) error {
	return apierrors.NewNotFound(mxlv1alpha1.GroupVersion.WithResource("mxlnodes").GroupResource(), name)
}
