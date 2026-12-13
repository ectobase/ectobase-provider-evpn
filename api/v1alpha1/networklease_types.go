// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NetworkLeaseSpec is one machine interface's address on a Network: the
// same at every epoch, so a live migration keeps it.
// +kubebuilder:validation:XValidation:rule="self.network == oldSelf.network && self.machineID == oldSelf.machineID && self.interface == oldSelf.interface && self.mac == oldSelf.mac && self.ip == oldSelf.ip",message="only grants may change"
type NetworkLeaseSpec struct {
	// Network is the Network's name, in the lease's namespace.
	Network string `json:"network"`
	// MachineID and Interface are the network subject: the Machine UID and
	// the interface name.
	MachineID string `json:"machineID"`
	Interface string `json:"interface"`
	// MAC is the interface's MAC address.
	MAC string `json:"mac"`
	// IP is the interface's IPv4 address in the Network's CIDR.
	IP string `json:"ip"`
	// Grants are the UIDs of the NetworkAttachments holding the lease; the
	// lease goes with the last.
	// +optional
	// +listType=set
	Grants []string `json:"grants,omitempty"`
}

// NetworkLease is the provider's IPAM record of one machine interface. It
// is named <machine UID>.<interface>, owned by its Network, and labelled
// evpn.ectobase.dev/network=<network>.
// +kubebuilder:object:root=true
// +kubebuilder:printcolumn:name="Network",type=string,JSONPath=`.spec.network`
// +kubebuilder:printcolumn:name="MAC",type=string,JSONPath=`.spec.mac`
// +kubebuilder:printcolumn:name="IP",type=string,JSONPath=`.spec.ip`
type NetworkLease struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec NetworkLeaseSpec `json:"spec"`
}

// NetworkLeaseList is a list of NetworkLeases.
// +kubebuilder:object:root=true
type NetworkLeaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NetworkLease `json:"items"`
}
