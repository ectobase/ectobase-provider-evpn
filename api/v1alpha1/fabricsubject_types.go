// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// FabricAttachment is one attachment the backend committed for a subject.
type FabricAttachment struct {
	// ID is the ERI attachment_id: the central NetworkAttachment's UID.
	ID string `json:"id"`
	// Epoch it was committed at.
	Epoch int64 `json:"epoch"`
	// Node is the VTEP address of the host it is plumbed on: the routes'
	// next hop.
	Node string `json:"node"`
	// MAC and IP are the interface's.
	MAC string `json:"mac"`
	// +optional
	IP string `json:"ip,omitempty"`
	// VNI is its Network's.
	VNI int32 `json:"vni"`
	// Context is the Commit's opaque context, kept to tell a changed Commit
	// (CONFLICT) from a repeated one.
	// +optional
	Context []byte `json:"context,omitempty"`
	// Released: withdrawn. Kept so that a Promote of the released holder
	// stays a no-op (ERI §7.4).
	// +optional
	Released bool `json:"released,omitempty"`
	// Fenced: a Fence revoked it (its epoch was at or below the watermark).
	// It is never originated again, an Unfence included, and its Commit is
	// FENCED.
	// +optional
	Fenced bool `json:"fenced,omitempty"`
}

// FabricAddressFence is one node address a subject's Fence cut off.
type FabricAddressFence struct {
	// Node is the address (an attachment's node, its VTEP).
	Node string `json:"node"`
	// BaseEpoch is the base epoch of the delegation whose cell sent the Fence;
	// 0 for central's. A cell's Unfence ends the fences of its own
	// delegation only, so central's of the same node stands beside it.
	// +optional
	// +kubebuilder:default=0
	BaseEpoch int64 `json:"baseEpoch"`
	// UpTo is the epoch the Fence fenced the subject up to.
	UpTo int64 `json:"upTo"`
	// Since is when the subject's Fence up to UpTo with the address came
	// first; the same Fence repeated leaves it, and one of a later epoch sets
	// it anew. The fence ends the backend's address-fence duration after it.
	Since metav1.Time `json:"since"`
	// Unfenced: the subject was unfenced since. The fence then ends as soon
	// as the subject has a live attachment above UpTo (it recovered); an
	// Unfence without one (its Machine was deleted) does not end it.
	// +optional
	Unfenced bool `json:"unfenced,omitempty"`
	// Ended: the fence ended (its subject recovered after its Unfence, its
	// node proved alive, or it expired). It is kept, so that the same Fence
	// repeated (up to UpTo) does not cut the node off again; a Fence of a
	// later epoch starts a new one. It goes with its FabricSubject; a
	// cell's goes once its delegation is over.
	// +optional
	Ended bool `json:"ended,omitempty"`
}

// FabricSubjectSpec is the backend's durable state of one network subject.
// +kubebuilder:validation:XValidation:rule="(has(self.leaderToken) ? self.leaderToken : 0) >= (has(oldSelf.leaderToken) ? oldSelf.leaderToken : 0)",message="the leader token never lowers: a deposed leader may not write"
type FabricSubjectSpec struct {
	// MachineID and Interface are the subject.
	MachineID string `json:"machineID"`
	Interface string `json:"interface"`
	// Tracker is the subject's eri/subject SubjectState (epochs, holders,
	// fence watermark, tombstones, the last delegation to a cell), as JSON.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Tracker *runtime.RawExtension `json:"tracker,omitempty"`
	// Attachments are the committed attachments, by id.
	// +optional
	// +listType=map
	// +listMapKey=id
	Attachments []FabricAttachment `json:"attachments,omitempty"`
	// AddressFences are the address fences this subject's Fences carried
	// (host_addresses), one per node address for central's and one for each
	// delegation's: while one stands, every attachment on that node, of
	// every subject, is cut off: not originated, and a Commit there held.
	// +optional
	// +listType=map
	// +listMapKey=node
	// +listMapKey=baseEpoch
	AddressFences []FabricAddressFence `json:"addressFences,omitempty"`
	// LeaderToken is the fencing token of the controller replica that wrote
	// or claimed the subject last: the FabricEpoch it drew when it became
	// the leader. It never lowers, so a deposed leader's write is refused
	// once its successor claimed the subject (which it does for every
	// subject before it serves).
	// +optional
	// +kubebuilder:validation:Minimum=0
	LeaderToken int64 `json:"leaderToken,omitempty"`
}

// FabricSubject is the evpn backend's record of one network subject
// (machine UID + interface), in the provider's system namespace: what the
// backend restores, and re-originates from, after a restart. One that was ever
// delegated to a cell is never deleted: it is what refuses that cell's late
// calls.
// +kubebuilder:object:root=true
// +kubebuilder:printcolumn:name="Machine",type=string,JSONPath=`.spec.machineID`
// +kubebuilder:printcolumn:name="Interface",type=string,JSONPath=`.spec.interface`
type FabricSubject struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec FabricSubjectSpec `json:"spec"`
}

// FabricSubjectList is a list of FabricSubjects.
// +kubebuilder:object:root=true
type FabricSubjectList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FabricSubject `json:"items"`
}
