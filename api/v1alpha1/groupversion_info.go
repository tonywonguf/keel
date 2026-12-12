// Package v1alpha1 holds the KVCluster API of the keel operator.
// +kubebuilder:object:generate=true
// +groupName=keel.tonywonguf.dev
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion is the group and version of the KVCluster API.
	GroupVersion = schema.GroupVersion{Group: "keel.tonywonguf.dev", Version: "v1alpha1"}

	// SchemeBuilder registers the API types with a scheme.
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	// AddToScheme adds the API types to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)
