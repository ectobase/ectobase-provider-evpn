// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AddressKind is what a NetworkAddressClaim claims.
// +kubebuilder:validation:Enum=IP;MAC
type AddressKind string

const (
	// AddressIP claims an IPv4 address of a Network.
	AddressIP AddressKind = "IP"
	// AddressMAC claims a MAC address on a Network.
	AddressMAC AddressKind = "MAC"
)

// NetworkAddressClaimSpec is one address of a Network and the network
// subject holding it.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a claim is immutable"
// +kubebuilder:validation:XValidation:rule="self.kind == 'IP' ? (isIP(self.address) && ip.isCanonical(self.address) && ip(self.address).family() == 4) : self.address.matches('^[0-9a-f][02468ace](:[0-9a-f]{2}){5}$')",message="address must be a canonical IPv4 address (kind IP) or a canonical unicast MAC (kind MAC)"
type NetworkAddressClaimSpec struct {
	// Network is the Network's name, in the claim's namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Network string `json:"network"`
	// Kind is IP or MAC.
	Kind AddressKind `json:"kind"`
	// Address is the claimed IPv4 address or MAC, canonical (a MAC lower
	// case, with colons).
	// +kubebuilder:validation:MaxLength=17
	Address string `json:"address"`
	// MachineID and Interface are the network subject that holds the
	// address: the Machine UID and the interface name.
	// +kubebuilder:validation:MinLength=1
	MachineID string `json:"machineID"`
	// +kubebuilder:validation:MinLength=1
	Interface string `json:"interface"`
}

// NetworkAddressClaim reserves one IP or MAC of a Network for one network
// subject. It is named ClaimName(network, kind, address), which the
// apiserver enforces, so two subjects can never claim one address: the
// second Create is AlreadyExists, whichever controller replica makes it.
// Prepare claims a subject's IP and MAC before it writes its NetworkLease;
// Release deletes them after the lease. Claims are owned by their Network
// and labelled evpn.ectobase.dev/network=<network> and
// evpn.ectobase.dev/subject=SubjectLabel(machine UID, interface).
//
// Only the provider writes claims: tenants must not be allowed to create,
// change or delete them (RBAC), or they could take or free another
// interface's address.
// +kubebuilder:object:root=true
// +kubebuilder:validation:XValidation:rule="self.metadata.name == self.spec.network + '.' + (self.spec.kind == 'IP' ? self.spec.address : 'mac.' + self.spec.address.replace(':', '-'))",message="name must be <network>.<ip> or <network>.mac.<mac with dashes>"
// +kubebuilder:printcolumn:name="Network",type=string,JSONPath=`.spec.network`
// +kubebuilder:printcolumn:name="Kind",type=string,JSONPath=`.spec.kind`
// +kubebuilder:printcolumn:name="Address",type=string,JSONPath=`.spec.address`
// +kubebuilder:printcolumn:name="Machine",type=string,JSONPath=`.spec.machineID`
// +kubebuilder:printcolumn:name="Interface",type=string,JSONPath=`.spec.interface`
type NetworkAddressClaim struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec NetworkAddressClaimSpec `json:"spec"`
}

// NetworkAddressClaimList is a list of NetworkAddressClaims.
// +kubebuilder:object:root=true
type NetworkAddressClaimList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NetworkAddressClaim `json:"items"`
}

// ClaimName is the name of the claim of address on network:
// <network>.<ip>, or <network>.mac.<mac> with dashes for colons (a name
// has no colons).
func ClaimName(network string, kind AddressKind, address string) string {
	if kind == AddressMAC {
		return network + ".mac." + strings.ReplaceAll(address, ":", "-")
	}
	return network + "." + address
}

// SubjectLabel is the evpn.ectobase.dev/subject label value of a network
// subject's claims: the first 32 hex digits of SHA-256(<machine
// UID>/<interface>), as the pair is too long for a label value.
func SubjectLabel(machineID, iface string) string {
	sum := sha256.Sum256([]byte(machineID + "/" + iface))
	return hex.EncodeToString(sum[:16])
}

// Holds reports whether the claim is the subject's.
func (c *NetworkAddressClaim) Holds(machineID, iface string) bool {
	return c.Spec.MachineID == machineID && c.Spec.Interface == iface
}
