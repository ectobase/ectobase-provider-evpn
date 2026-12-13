// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package v1alpha1 is the evpn.ectobase.dev/v1alpha1 API: the tenant's
// Network, and the provider's own records: NetworkLease and
// NetworkAddressClaim (IPAM), NetworkVNIClaim (VNIs), FabricSubject and
// FabricEpoch (the backend and its leader token).
// Central's kube-apiserver serves them as CRDs (config/crd).
// +kubebuilder:object:generate=true
// +groupName=evpn.ectobase.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is evpn.ectobase.dev/v1alpha1.
	GroupVersion = schema.GroupVersion{Group: "evpn.ectobase.dev", Version: "v1alpha1"}
	// SchemeBuilder registers the group's types.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)
	// AddToScheme adds the group's types to a scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

const (
	// Group is the API group, the apiGroup a Machine interface's attachment
	// ref names.
	Group = "evpn.ectobase.dev"
	// KindNetwork is the kind a Machine interface's attachment ref names.
	KindNetwork = "Network"
	// LabelNetwork carries a NetworkLease's Network name.
	LabelNetwork = "evpn.ectobase.dev/network"
	// LabelSubject carries a NetworkAddressClaim's SubjectLabel.
	LabelSubject = "evpn.ectobase.dev/subject"
	// AnnotationLease marks a NetworkAddressClaim with the UID of the
	// NetworkLease that uses it (Prepare binds a new lease's claims).
	AnnotationLease = "evpn.ectobase.dev/lease-uid"
	// LabelFabric selects the MachinePools whose hosts run the evpn agent:
	// evpn.ectobase.dev/fabric=<fabric>.
	LabelFabric = "evpn.ectobase.dev/fabric"
	// FinalizerNetwork keeps a Network while a NetworkLease of it exists.
	FinalizerNetwork = "evpn.ectobase.dev/network"
	// ConditionReady: the Network has its VNI.
	ConditionReady = "Ready"
	// ReasonAllocated: the Network got its VNI.
	ReasonAllocated = "Allocated"
	// ReasonVNIRangeExhausted: every VNI of the range is taken.
	ReasonVNIRangeExhausted = "VNIRangeExhausted"
	// ReasonVNIConflict: the Network's VNI is claimed by another Network.
	ReasonVNIConflict = "VNIConflict"
	// ConditionMTUCapped: spec.mtu is above the fabric MTU minus 50, and
	// status.mtu has the cap instead. Absent when it is not capped.
	ConditionMTUCapped = "MTUCapped"
	// ReasonFabricMTU: the cap is the controller's --fabric-mtu minus 50.
	ReasonFabricMTU = "FabricMTU"
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion,
		&Network{}, &NetworkList{},
		&NetworkLease{}, &NetworkLeaseList{},
		&NetworkAddressClaim{}, &NetworkAddressClaimList{},
		&NetworkVNIClaim{}, &NetworkVNIClaimList{},
		&FabricSubject{}, &FabricSubjectList{},
		&FabricEpoch{}, &FabricEpochList{},
	)
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
