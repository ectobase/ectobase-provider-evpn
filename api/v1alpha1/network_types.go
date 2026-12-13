// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NetworkSpec is a tenant's L2 network.
// +kubebuilder:validation:XValidation:rule="has(self.mtu) == has(oldSelf.mtu) && (!has(self.mtu) || self.mtu == oldSelf.mtu)",message="mtu is immutable: the grants' contexts carry it"
type NetworkSpec struct {
	// CIDR is the network's IPv4 prefix (a network address, /16 to /30),
	// from which every interface gets its address. Networks are separate L2
	// domains, so their CIDRs may overlap.
	// Immutable.
	// +kubebuilder:validation:XValidation:rule="isCIDR(self) && cidr(self).ip().family() == 4",message="cidr must be an IPv4 CIDR"
	// +kubebuilder:validation:XValidation:rule="!isCIDR(self) || cidr(self).prefixLength() <= 30",message="cidr must have room for an interface: a prefix of /30 or shorter"
	// +kubebuilder:validation:XValidation:rule="!isCIDR(self) || cidr(self).prefixLength() >= 16",message="cidr must be a prefix of /16 or longer"
	// +kubebuilder:validation:XValidation:rule="!isCIDR(self) || cidr(self) == cidr(self).masked()",message="cidr must be a network address: its host bits zero"
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="cidr is immutable"
	CIDR string `json:"cidr"`
	// MTU of the network's interfaces, at most the fabric MTU minus the
	// VXLAN overhead of 50 bytes (the controller's --fabric-mtu), which is
	// the default. Immutable.
	// +optional
	// +kubebuilder:validation:Minimum=576
	// +kubebuilder:validation:Maximum=9000
	MTU int32 `json:"mtu,omitempty"`
}

// NetworkStatus is what the provider allocated for a Network.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.vni) || (has(self.vni) && self.vni == oldSelf.vni)",message="vni is set once"
type NetworkStatus struct {
	// VNI is the network's VXLAN network identifier, from the operator's
	// range (the controller's --vni-range).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:validation:XValidation:rule="oldSelf == 0 || self == oldSelf",message="vni is set once"
	VNI int32 `json:"vni,omitempty"`
	// MTU is the MTU in effect: spec.mtu (capped at the fabric MTU minus
	// 50, which the condition MTUCapped reports), or the default; set once.
	// +optional
	MTU int32 `json:"mtu,omitempty"`
	// Conditions: Ready once the network has its VNI; MTUCapped when
	// spec.mtu was above the fabric MTU minus 50.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Network is a tenant L2 network over the EVPN fabric. A Machine interface
// attaches to it with attachment {className: evpn, ref: {apiGroup:
// evpn.ectobase.dev, kind: Network, name}}, from the same namespace.
// Its name has at most 63 characters: it is the value of the
// evpn.ectobase.dev/network label of its leases and claims.
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 63",message="a Network's name has at most 63 characters (a label value)"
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
