// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/subject"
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
	// maxCellEnd is the same for the Withdraw of an attachment that was never
	// committed, which leaves a tombstone of some 50 bytes. The Withdraw of a
	// committed one makes the subject smaller, and a Fence adds a mark to what was
	// committed: neither is ever refused.
	maxCellEnd = 512 << 10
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
		return status.Errorf(codes.ResourceExhausted, "subject %s has %d bytes of attachments and releases, and a cell may use %d: fence or release its older epochs", next.Key(), n, limit)
	}
	return nil
}

// over reports whether epoch is over by the epochs of st alone: nothing at it is
// ever admitted again. Its Commit and its Promote are FENCED or STALE_EPOCH.
func over(st *subject.SubjectState, epoch int64) bool {
	return st != nil && (epoch <= st.FencedUpTo || epoch < st.Active)
}

// compact drops from next, which replaces cur, what no longer decides anything,
// so that a subject stays small however many epochs it goes through:
//   - A released attachment whose epoch is over, with its tombstone, once the
//     speaker holds none of its routes and no reflector has one from a previous
//     leader. Until then a Fence has to look for them (cutOff). Not in the write
//     that releases it, as a repeated Withdraw has to look for the routes again.
//   - The tombstone of a cell's attachment whose epoch is over, committed or not.
//   - The epoch of a released migration target that is over.
//
// The epochs answer every late call of what is dropped as the entry did, but for
// one: its id at a new epoch is taken, and was CONFLICT. Core does not send that: an
// id is that of one grant, and core never changes the epoch of a grant.
//
// The tombstone of an attachment that was withdrawn before any Commit stays with
// the subject: nothing here says of which epoch it was.
//
// Called with mu held.
func (b *Backend) compact(ctx context.Context, cur, next *Subject) {
	st := next.Tracker
	if st == nil {
		return
	}
	st.ReleasedTargets = slices.DeleteFunc(st.ReleasedTargets, func(epoch int64) bool { return over(st, epoch) })
	var gone []string
	for id, a := range next.Attachments {
		if a.Released && cur.Attachments[id].Released && over(st, a.Epoch) && b.holds(keysOfAttachment(a)) {
			gone = append(gone, id)
		}
	}
	if len(gone) > 0 {
		if left, err := b.cfg.Originator.FromOthers(ctx); err == nil {
			shown := map[string]bool{}
			for _, r := range left {
				shown[r.Key()] = true
			}
			dropped := map[string]bool{}
			for _, id := range gone {
				if !shown[keysOfAttachment(next.Attachments[id])[0]] {
					delete(next.Attachments, id)
					dropped[id] = true
				}
			}
			st.ReleasedIDs = slices.DeleteFunc(st.ReleasedIDs, func(id string) bool { return dropped[id] })
		}
	}
	d := next.delegation()
	st.ReleasedIDs = slices.DeleteFunc(st.ReleasedIDs, func(id string) bool {
		epoch, ok := epochOf(d, id)
		return ok && over(st, epoch)
	})
}

// epochOf returns the epoch of id, an attachment of d's cell
// (<base attachment>.<epoch>), and false for any other. d may be nil.
func epochOf(d *subject.DelegationState, id string) (int64, bool) {
	if d == nil || d.BaseAttachmentID == "" {
		return 0, false
	}
	suffix, ok := strings.CutPrefix(id, d.BaseAttachmentID+".")
	if !ok {
		return 0, false
	}
	epoch, err := strconv.ParseInt(suffix, 10, 64)
	return epoch, err == nil
}
