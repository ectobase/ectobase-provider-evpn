// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NetworkSpec is a tenant's L2 network.
type NetworkSpec struct {
	// CIDR is the network's IPv4 prefix, from which every interface gets its
	// address. Networks are separate L2 domains, so their CIDRs may overlap.
	// Immutable.
	// +kubebuilder:validation:XValidation:rule="isCIDR(self) && cidr(self).ip().family() == 4",message="cidr must be an IPv4 CIDR"
	// +kubebuilder:validation:XValidation:rule="!isCIDR(self) || cidr(self).prefixLength() <= 30",message="cidr must have room for an interface: a prefix of /30 or shorter"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="cidr is immutable"
	CIDR string `json:"cidr"`
	// MTU of the network's interfaces. Default: the fabric MTU minus the
	// VXLAN overhead of 50 bytes (the controller's --fabric-mtu).
	// +optional
	// +kubebuilder:validation:Minimum=576
	// +kubebuilder:validation:Maximum=9000
	MTU int32 `json:"mtu,omitempty"`
}

// NetworkStatus is what the provider allocated for a Network.
type NetworkStatus struct {
	// VNI is the network's VXLAN network identifier, from the operator's
	// range (the controller's --vni-range).
	// +optional
	VNI int32 `json:"vni,omitempty"`
	// MTU is the MTU in effect: spec.mtu, or the default.
	// +optional
	MTU int32 `json:"mtu,omitempty"`
	// Conditions: Ready once the network has its VNI.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Network is a tenant L2 network over the EVPN fabric. A Machine interface
// attaches to it with attachment {className: evpn, ref: {apiGroup:
// evpn.ectobase.dev, kind: Network, name}}, from the same namespace.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="CIDR",type=string,JSONPath=`.spec.cidr`
// +kubebuilder:printcolumn:name="VNI",type=integer,JSONPath=`.status.vni`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
type Network struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NetworkSpec   `json:"spec"`
	Status NetworkStatus `json:"status,omitempty"`
}

// NetworkList is a list of Networks.
// +kubebuilder:object:root=true
type NetworkList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Network `json:"items"`
}
