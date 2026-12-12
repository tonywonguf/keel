package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Phase values of a KVCluster.
const (
	PhaseCreating  = "Creating"
	PhaseRunning   = "Running"
	PhaseScaling   = "Scaling"
	PhaseUpgrading = "Upgrading"
	PhaseDegraded  = "Degraded"
)

// Condition types of a KVCluster.
const (
	// ConditionAvailable is true when the cluster has a leader and a quorum.
	ConditionAvailable = "Available"
	// ConditionProgressing is true while the operator scales or upgrades the cluster.
	ConditionProgressing = "Progressing"
)

// StorageSpec describes the persistent volume of each member.
type StorageSpec struct {
	// Size is the size of the data volume of each member.
	// +kubebuilder:default="1Gi"
	Size resource.Quantity `json:"size,omitempty"`

	// StorageClassName is the storage class of the data volume. Empty means the default class.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
}

// KVClusterSpec is the desired state of a KVCluster.
// +kubebuilder:validation:XValidation:rule="self.replicas % 2 == 1",message="replicas must be odd"
type KVClusterSpec struct {
	// Replicas is the number of raft members. It must be odd, from 3 to 7.
	// +kubebuilder:validation:Minimum=3
	// +kubebuilder:validation:Maximum=7
	// +kubebuilder:default=3
	Replicas int32 `json:"replicas"`

	// Image is the keel-kv container image.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Storage is the data volume of each member.
	// +optional
	Storage StorageSpec `json:"storage,omitempty"`

	// Resources are the compute resources of each member.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
}

// Member is one raft member as the leader reports it.
type Member struct {
	// ID is the raft id of the member.
	ID int64 `json:"id"`
	// PeerURL is the raft peer address of the member.
	PeerURL string `json:"peerURL"`
	// Ready is true when the pod is ready and its applied index is caught up.
	Ready bool `json:"ready"`
}

// KVClusterStatus is the observed state of a KVCluster.
type KVClusterStatus struct {
	// Replicas is the replica count of the StatefulSet.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// ReadyReplicas is the number of members that are ready and caught up.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// Leader is the raft id of the current leader. Zero means no known leader.
	// +optional
	Leader int64 `json:"leader,omitempty"`
	// Term is the raft term of the current leader.
	// +optional
	Term int64 `json:"term,omitempty"`
	// Members is the raft membership as the leader reports it.
	// +optional
	Members []Member `json:"members,omitempty"`
	// Phase is a short summary of the cluster state.
	// +optional
	Phase string `json:"phase,omitempty"`
	// ObservedGeneration is the generation of the spec that the operator last handled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Conditions are the detailed conditions of the cluster.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// KVCluster is a replicated keel key-value store.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=kvc
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Leader",type=integer,JSONPath=`.status.leader`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type KVCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KVClusterSpec   `json:"spec,omitempty"`
	Status KVClusterStatus `json:"status,omitempty"`
}

// KVClusterList is a list of KVCluster objects.
// +kubebuilder:object:root=true
type KVClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KVCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KVCluster{}, &KVClusterList{})
}
