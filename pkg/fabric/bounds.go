// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"

	evpnv1alpha1 "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
)

// A subject is one object of the API server, which takes at most 1.5 MiB. A
// cell adds to it with every epoch it commits, fences or releases, and must
// not fill it: central's Fence could not be written then, and the cell not
// be cut off. So a cell's calls stop well below: the rest is central's.
const (
	// maxCellCommit is the size of the subject's spec above which a cell's
	// Commit that adds to it is refused. The API server adds about as much
	// again for the owners of each field.
	maxCellCommit = 256 << 10
	// maxCellEnd is the same for what ends an epoch and still adds: a Fence with
	// host addresses, and the Withdraw of an attachment that was never
	// committed, which leaves a tombstone of some 50 bytes. The Withdraw of a
	// committed one makes the subject smaller, and a Fence without addresses
	// adds a mark to what was committed: neither is ever refused.
	maxCellEnd = 512 << 10
	// maxFenceAddresses is how many addresses of a lost host one Fence cuts
	// off. Core gives a cell's host at most 16.
	maxFenceAddresses = 64
)

// size is about how large s is as a stored spec.
func (s *Subject) size() int {
	obj, err := toObject(s, "")
	if err != nil {
		return 0
	}
	b, _ := json.Marshal(obj.Spec)
	return len(b)
}

// bounded refuses next, a cell's change of cur, if it adds to a subject that
// is larger than limit.
func bounded(cur, next *Subject, limit int) error {
	if n := next.size(); n > limit && n > cur.size() {
		return status.Errorf(codes.ResourceExhausted, "subject %s has %d bytes of attachments, address fences and releases, and a cell may use %d: fence or release its older epochs", next.Key(), n, limit)
	}
	return nil
}

// compact drops from next, which replaces cur, what no longer decides
// anything. It does so only for a subject that was ever delegated: such a one
// is kept for good (collect), and a cell may add to it.
//   - A released attachment, once the speaker holds none of its routes: the
//     record alone refuses it from then on. Not in the write that releases it,
//     as a repeated Withdraw has to look for the routes again.
//   - The tombstone of a cell's attachment at or below the watermark, which
//     refuses it as well.
//   - An ended address fence of a delegation that is over: it is kept against
//     the same Fence repeated, which only that cell sends.
//
// Called with mu held.
func (b *Backend) compact(cur, next *Subject) {
	d := next.delegation()
	if d == nil {
		return
	}
	maps.DeleteFunc(next.Attachments, func(id string, a evpnv1alpha1.FabricAttachment) bool {
		return a.Released && cur.Attachments[id].Released && b.holds(keysOfAttachment(a))
	})
	maps.DeleteFunc(next.AddressFences, func(k fenceKey, f evpnv1alpha1.FabricAddressFence) bool {
		return f.Ended && k.base != 0 && (d.Ended || k.base != d.BaseEpoch)
	})
	if d.BaseAttachmentID == "" {
		return
	}
	next.Tracker.ReleasedIDs = slices.DeleteFunc(next.Tracker.ReleasedIDs, func(id string) bool {
		epoch, ok := epochOf(d, id)
		return ok && epoch <= next.Tracker.FencedUpTo
	})
}

// epochOf returns the epoch of id, an attachment of d's cell
// (<base attachment>.<epoch>), and false for any other.
func epochOf(d *subject.DelegationState, id string) (int64, bool) {
	suffix, ok := strings.CutPrefix(id, d.BaseAttachmentID+".")
	if !ok {
		return 0, false
	}
	epoch, err := strconv.ParseInt(suffix, 10, 64)
	return epoch, err == nil
}

// fenceNodes returns the nodes the Fence of s with the host addresses addrs
// cuts off, and why those may miss the lost host ("": they do not, as far as
// their number goes). A cell's Fence with too many is refused. Central's never
// is: it keeps the first ones, and those the subject was committed on before
// any other, as they tell the lost host.
func fenceNodes(s *Subject, addrs []string, ref *corev1alpha1.DelegationRef) (nodes map[string]bool, missed string, err error) {
	all := canonical(addrs)
	if len(all) <= maxFenceAddresses {
		return all, "", nil
	}
	if ref != nil {
		return nil, "", status.Errorf(codes.InvalidArgument, "a Fence with %d host addresses: at most %d are taken", len(all), maxFenceAddresses)
	}
	nodes = map[string]bool{}
	for _, a := range s.Attachments {
		if all[a.Node] && !a.Released && len(nodes) < maxFenceAddresses {
			nodes[a.Node] = true
		}
	}
	if len(nodes) == 0 {
		missed = fmt.Sprintf("the lost host has %d addresses, of which the first %d are cut off, and nothing tells which is its VTEP", len(all), maxFenceAddresses)
	}
	for _, n := range slices.Sorted(maps.Keys(all)) {
		if len(nodes) < maxFenceAddresses {
			nodes[n] = true
		}
	}
	return nodes, missed, nil
}
