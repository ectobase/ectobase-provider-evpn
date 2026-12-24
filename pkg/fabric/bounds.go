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

// compact drops from next, which replaces cur, what no longer decides
// anything. It does so only for a subject that was ever delegated: such a one
// is kept for good (collect), and a cell may add to it.
//   - A released attachment, once the speaker holds none of its routes and no
//     reflector has one from a previous leader: the record alone refuses it from
//     then on. Until then a Fence has to look for them (cutOff). Not in the write
//     that releases it, as a repeated Withdraw has to look for the routes again.
//   - The tombstone of a cell's attachment at or below the watermark, which
//     refuses it as well.
//
// Called with mu held.
func (b *Backend) compact(ctx context.Context, cur, next *Subject) {
	d := next.delegation()
	if d == nil {
		return
	}
	var gone []string
	for id, a := range next.Attachments {
		if a.Released && cur.Attachments[id].Released && b.holds(keysOfAttachment(a)) {
			gone = append(gone, id)
		}
	}
	if len(gone) > 0 {
		if left, err := b.cfg.Originator.FromOthers(ctx); err == nil {
			shown := map[string]bool{}
			for _, r := range left {
				shown[r.Key()] = true
			}
			for _, id := range gone {
				if !shown[keysOfAttachment(next.Attachments[id])[0]] {
					delete(next.Attachments, id)
				}
			}
		}
	}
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
