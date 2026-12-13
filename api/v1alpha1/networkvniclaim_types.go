// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"strconv"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NetworkReference names a Network across namespaces, and the incarnation
// of it by UID.
type NetworkReference struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	UID string `json:"uid"`
}

// NetworkVNIClaimSpec is one VNI and the Network holding it.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a claim is immutable"
type NetworkVNIClaimSpec struct {
	// VNI is the claimed VXLAN network identifier.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	VNI int32 `json:"vni"`
	// Network holds it.
	Network NetworkReference `json:"network"`
}

// NetworkVNIClaim reserves one VNI of the fabric for one Network. It is
// cluster-scoped and named VNIClaimName(vni), which the apiserver
// enforces, so two Networks can never claim one VNI: the second Create is
// AlreadyExists, whichever controller replica makes it. The Network
// controller claims a Network's VNI before it writes status.vni, and
// deletes the claim when the Network's finalizer lets it go (after its
// last NetworkLease). A cluster-scoped object cannot be owned by a
// namespaced one, so the claim names its Network (and its UID) instead of
// an owner reference; it is labelled evpn.ectobase.dev/network=<name>.
//
// Only the provider writes claims: tenants must not be allowed to create,
// change or delete them (RBAC).
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:validation:XValidation:rule="self.metadata.name == string(self.spec.vni)",message="name must be the VNI"
// +kubebuilder:printcolumn:name="VNI",type=integer,JSONPath=`.spec.vni`
// +kubebuilder:printcolumn:name="Namespace",type=string,JSONPath=`.spec.network.namespace`
// +kubebuilder:printcolumn:name="Network",type=string,JSONPath=`.spec.network.name`
type NetworkVNIClaim struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec NetworkVNIClaimSpec `json:"spec"`
}

// NetworkVNIClaimList is a list of NetworkVNIClaims.
// +kubebuilder:object:root=true
type NetworkVNIClaimList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NetworkVNIClaim `json:"items"`
}

// VNIClaimName is the name of the claim of vni: its decimal digits.
func VNIClaimName(vni int32) string { return strconv.Itoa(int(vni)) }

// Holds reports whether the claim is n's (this incarnation of it).
func (c *NetworkVNIClaim) Holds(n *Network) bool { return c.Spec.Network.UID == string(n.UID) }
