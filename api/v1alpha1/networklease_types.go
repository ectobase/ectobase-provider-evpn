// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NetworkLeaseSpec is one machine interface's address on a Network: the
// same at every epoch, so a live migration keeps it.
// +kubebuilder:validation:XValidation:rule="self.network == oldSelf.network && self.machineID == oldSelf.machineID && self.interface == oldSelf.interface && self.mac == oldSelf.mac && self.ip == oldSelf.ip",message="only grants may change"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.machine) || (has(self.machine) && self.machine == oldSelf.machine)",message="machine is set once"
type NetworkLeaseSpec struct {
	// Network is the Network's name, in the lease's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Network string `json:"network"`
	// MachineID and Interface are the network subject: the Machine UID and
	// the interface name.
	// +kubebuilder:validation:MinLength=1
	MachineID string `json:"machineID"`
	// +kubebuilder:validation:MinLength=1
	Interface string `json:"interface"`
	// MAC is the interface's MAC address: unicast, lower case, with colons.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{2}(:[0-9a-f]{2}){5}$`
	// +kubebuilder:validation:XValidation:rule="self.matches('^.[02468ace]')",message="mac must be a unicast address"
	MAC string `json:"mac"`
	// IP is the interface's IPv4 address in the Network's CIDR.
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:XValidation:rule="isIP(self) && ip.isCanonical(self) && ip(self).family() == 4",message="ip must be a canonical IPv4 address"
	IP string `json:"ip"`
	// Machine is the Machine's name, in the lease's namespace. The lease
	// stays, with or without grants, while that Machine (with the UID
	// MachineID) wants it: it exists, is not being deleted, and has the
	// interface on the Network. Empty on a lease that predates the field:
	// such a lease goes with its last grant.
	// +optional
	Machine string `json:"machine,omitempty"`
	// Grants are the UIDs of the NetworkAttachments holding the lease. A
	// recovery or an offline migration releases the old epoch's grant
	// before it prepares the new one's, so the lease outlives its last
	// grant while its Machine wants it.
	// +optional
	// +listType=set
	Grants []string `json:"grants,omitempty"`
}

// NetworkLease is the provider's IPAM record of one machine interface on
// one Network. It is named <machine UID>.<interface>.<network> (one made
// before leases were per Network: <machine UID>.<interface>), owned by its
// Network, and labelled evpn.ectobase.dev/network=<network>.
//
// Only the provider writes NetworkLeases: tenants must not be allowed to
// create or change them (RBAC), or they could take another interface's
// address.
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
