// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// FabricEpochName is the name of the one FabricEpoch in the controller's
// namespace.
const FabricEpochName = "leader"

// FabricEpochSpec is the last leader token handed out.
// +kubebuilder:validation:XValidation:rule="self.epoch >= oldSelf.epoch",message="the epoch never lowers"
type FabricEpochSpec struct {
	// Epoch is the leader token of the latest leader: each new leader
	// raises it by one (an update at the version it read) and writes it
	// into the FabricSubjects (spec.leaderToken).
	// +kubebuilder:validation:Minimum=0
	Epoch int64 `json:"epoch"`
	// Cells tells which cells the latest leader serves (a hash of their
	// names and UIDs; empty: none), for a replica that would serve others to
	// say so.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	Cells string `json:"cells,omitempty"`
}

// FabricEpoch is the evpn controller's leader-token counter, in the
// controller's namespace next to the FabricSubjects: a controller replica
// that became the leader raises it, and writes with the value it got, so
// the FabricSubjects refuse its predecessor's writes. It is separate from
// the leader-election Lease, whose leaseTransitions restart at 0 when the
// Lease is deleted. Deleted itself, the next leader creates it again
// above the highest token stored in a FabricSubject.
// +kubebuilder:object:root=true
// +kubebuilder:resource:path=fabricepochs,singular=fabricepoch
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'leader'",message="the one FabricEpoch is named leader"
// +kubebuilder:printcolumn:name="Epoch",type=integer,JSONPath=`.spec.epoch`
type FabricEpoch struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec FabricEpochSpec `json:"spec"`
}

// FabricEpochList is a list of FabricEpochs.
// +kubebuilder:object:root=true
type FabricEpochList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FabricEpoch `json:"items"`
}
