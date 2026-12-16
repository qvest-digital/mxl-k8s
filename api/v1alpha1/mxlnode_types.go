package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MxlNodeType is what an MxlNode stands for.
// +kubebuilder:validation:Enum=Node
type MxlNodeType string

const (
	// MxlNodeTypeNode is a Kubernetes Node of this cluster. The operator
	// creates its MxlNode, owned by the Node, and keeps it in step with
	// it.
	MxlNodeTypeNode MxlNodeType = "Node"
)

// ConditionTypeNodeReady reports whether an MxlNode can take part in
// moving flows. For type Node it is the Node's own Ready condition,
// copied by the operator.
const ConditionTypeNodeReady = "Ready"

// MxlNodeSpec describes a node.
type MxlNodeSpec struct {
	// Type is what the node stands for. Immutable.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="type is immutable"
	Type MxlNodeType `json:"type"`
}

// MxlNodeStatus reports the node's state.
type MxlNodeStatus struct {
	// Conditions carries Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// LastSeen is when the node last reported itself. For type Node it
	// is the lastHeartbeatTime of the Node's Ready condition.
	// +optional
	LastSeen *metav1.Time `json:"lastSeen,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=mxln
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=Type,type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=`.metadata.creationTimestamp`

// MxlNode is a node mxl-k8s moves flows to and from. Its name is the
// node name every other kind carries, in MxlFlow locations,
// MxlFlowMirror source and target nodes, MxlDomain node entries and
// Lease names. A node has departed once neither its MxlNode nor a
// Kubernetes Node of the same name exists.
type MxlNode struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec   MxlNodeSpec   `json:"spec"`
	Status MxlNodeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// MxlNodeList is a list of MxlNode resources.
type MxlNodeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MxlNode `json:"items"`
}
