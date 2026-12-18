package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MxlNodeType is what an MxlNode stands for.
// +kubebuilder:validation:Enum=Node;SatelliteHost;SatelliteCluster
type MxlNodeType string

const (
	// MxlNodeTypeNode is a Kubernetes Node of this cluster. The operator
	// creates its MxlNode, owned by the Node, and keeps it in step with
	// it.
	MxlNodeTypeNode MxlNodeType = "Node"
	// MxlNodeTypeSatelliteHost is a host outside the cluster that
	// exchanges flows with it.
	MxlNodeTypeSatelliteHost MxlNodeType = "SatelliteHost"
	// MxlNodeTypeSatelliteCluster is another cluster, which appears to
	// this one as a single node.
	MxlNodeTypeSatelliteCluster MxlNodeType = "SatelliteCluster"
)

// ConditionTypeNodeReady reports whether an MxlNode can take part in
// moving flows. For type Node it is the Node's own Ready condition,
// copied by the operator.
const ConditionTypeNodeReady = "Ready"

// MxlNodeSpec describes a node.
//
// +kubebuilder:validation:XValidation:rule="self.type == 'Node' ? !has(self.satellite) : has(self.satellite)",message="satellite is required for the satellite types and refused for type Node"
// +kubebuilder:validation:XValidation:rule="self.type == 'SatelliteCluster' ? has(self.satellite) && has(self.satellite.cluster) : !has(self.satellite) || !has(self.satellite.cluster)",message="satellite.cluster is required for type SatelliteCluster and refused for the other types"
type MxlNodeSpec struct {
	// Type is what the node stands for. Immutable.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="type is immutable"
	Type MxlNodeType `json:"type"`

	// Satellite describes a node of a satellite type. Required for
	// SatelliteHost and SatelliteCluster, refused for Node.
	// +optional
	Satellite *MxlNodeSatellite `json:"satellite,omitempty"`
}

// MxlNodeSatellite describes a node outside this cluster.
type MxlNodeSatellite struct {
	// Providers are the libmxl-fabrics providers admitted for mirrors to
	// and from this node. Empty admits every provider the node reports.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=3
	// +kubebuilder:validation:XValidation:rule="self.all(p, p in ['tcp', 'verbs', 'efa'])",message="providers admits tcp, verbs and efa"
	Providers []MxlFabricsProvider `json:"providers,omitempty"`

	// Cluster describes the link to another cluster. Required for type
	// SatelliteCluster, refused for the other types.
	// +optional
	Cluster *MxlNodeSatelliteCluster `json:"cluster,omitempty"`
}

// MxlNodeClusterRole is what this cluster is toward a peer cluster.
// +kubebuilder:validation:Enum=Leader;Follower
type MxlNodeClusterRole string

const (
	// MxlNodeClusterRoleLeader owns the certificate authority and
	// enrols the peer.
	MxlNodeClusterRoleLeader MxlNodeClusterRole = "Leader"
	// MxlNodeClusterRoleFollower enrols with the peer and opens the
	// control stream to it.
	MxlNodeClusterRoleFollower MxlNodeClusterRole = "Follower"
)

// MxlNodeSatelliteCluster describes the link to a peer cluster.
//
// +kubebuilder:validation:XValidation:rule="self.role == 'Follower' || (!has(self.tokenSecretRef) && !has(self.caPin))",message="tokenSecretRef and caPin are only for role Follower"
type MxlNodeSatelliteCluster struct {
	// Role is what this cluster is toward the peer.
	// +kubebuilder:validation:Required
	Role MxlNodeClusterRole `json:"role"`

	// TokenSecretRef names the Secret holding the enrolment token the
	// leader issued. Role Follower only, read until the enrolment is
	// Enrolled.
	// +optional
	TokenSecretRef *SecretKeyRef `json:"tokenSecretRef,omitempty"`

	// CAPin is the hash of the public key of the leader's certificate
	// authority, as the leader publishes it in
	// status.certificateAuthority.pin. Role Follower only, read until
	// the enrolment is Enrolled.
	// +optional
	// +kubebuilder:validation:Pattern=`^sha256:[0-9a-f]{64}$`
	CAPin string `json:"caPin,omitempty"`
}

// SecretKeyRef names one key of a Secret.
type SecretKeyRef struct {
	// Namespace is the Secret's namespace.
	// +kubebuilder:validation:Required
	Namespace string `json:"namespace"`

	// Name is the Secret's name.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Key is the key within the Secret's data.
	// +kubebuilder:validation:Required
	Key string `json:"key"`
}

// MxlNodeEnrolmentState is where a satellite stands in its enrolment.
// +kubebuilder:validation:Enum=Pending;Enrolled;Expired
type MxlNodeEnrolmentState string

const (
	// MxlNodeEnrolmentPending waits for the satellite to enrol with its
	// token.
	MxlNodeEnrolmentPending MxlNodeEnrolmentState = "Pending"
	// MxlNodeEnrolmentEnrolled has issued the satellite a certificate.
	MxlNodeEnrolmentEnrolled MxlNodeEnrolmentState = "Enrolled"
	// MxlNodeEnrolmentExpired let the token or the certificate lapse.
	// The satellite enrols again with a new token.
	MxlNodeEnrolmentExpired MxlNodeEnrolmentState = "Expired"
)

// MxlNodeEnrolment reports a satellite's enrolment.
type MxlNodeEnrolment struct {
	// State is where the enrolment stands.
	// +optional
	State MxlNodeEnrolmentState `json:"state,omitempty"`

	// TokenExpiresAt is when the enrolment token stops being accepted.
	// +optional
	TokenExpiresAt *metav1.Time `json:"tokenExpiresAt,omitempty"`

	// TokenSecretRef names the Secret holding the enrolment token,
	// never the token itself.
	// +optional
	TokenSecretRef *SecretKeyRef `json:"tokenSecretRef,omitempty"`
}

// MxlNodeCertificateAuthority reports the certificate authority that
// signs a satellite's certificate.
type MxlNodeCertificateAuthority struct {
	// Pin is the hash of the authority's public key.
	// +optional
	// +kubebuilder:validation:Pattern=`^sha256:[0-9a-f]{64}$`
	Pin string `json:"pin,omitempty"`

	// BundleRef names the ConfigMap or Secret holding the authority's
	// certificate bundle.
	// +optional
	BundleRef *BundleRef `json:"bundleRef,omitempty"`
}

// BundleRef names one key of a ConfigMap or Secret.
type BundleRef struct {
	// Kind is ConfigMap or Secret.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=ConfigMap;Secret
	Kind string `json:"kind"`

	// Namespace is the object's namespace.
	// +kubebuilder:validation:Required
	Namespace string `json:"namespace"`

	// Name is the object's name.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Key is the key within the object's data.
	// +kubebuilder:validation:Required
	Key string `json:"key"`
}

// MxlNodeCertificate reports the certificate a satellite uses.
type MxlNodeCertificate struct {
	// NotAfter is when the certificate expires.
	// +optional
	NotAfter *metav1.Time `json:"notAfter,omitempty"`

	// Serial is the certificate's serial number.
	// +optional
	Serial string `json:"serial,omitempty"`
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

	// Enrolment reports the enrolment of a node of a satellite type.
	// +optional
	Enrolment *MxlNodeEnrolment `json:"enrolment,omitempty"`

	// CertificateAuthority reports the authority that signs the
	// certificate of a node of a satellite type.
	// +optional
	CertificateAuthority *MxlNodeCertificateAuthority `json:"certificateAuthority,omitempty"`

	// Certificate reports the certificate a node of a satellite type
	// currently uses.
	// +optional
	Certificate *MxlNodeCertificate `json:"certificate,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=mxln
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name=Type,type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name=Ready,type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name=Enrolment,type=string,JSONPath=`.status.enrolment.state`
// +kubebuilder:printcolumn:name=Age,type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.spec.type == 'Node' || self.metadata.name.startsWith('st-')",message="the name of a satellite type starts with st-"

// MxlNode is a node mxl-k8s moves flows to and from: a Kubernetes Node
// of this cluster, a host outside it, or another cluster, which appears
// to this one as a single node. Its name is the node name every other
// kind uses (MxlFlow, MxlFlowMirror, MxlDomain, ...), one namespace
// across all types; the name of a satellite type starts with "st-". A
// node has departed if both its MxlNode and a Kubernetes Node of the
// same name are gone.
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
