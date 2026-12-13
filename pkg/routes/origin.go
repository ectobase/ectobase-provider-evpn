// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package routes

import (
	"math"

	"github.com/ectobase/ectobase/eri/subject"
)

// Attachment is a committed attachment, as the backend records it.
type Attachment struct {
	ID    string
	Epoch int64
	Node  string
	MAC   string
	IP    string
	VNI   uint32
	// Released or Suppressed attachments are never originated.
	Released, Suppressed bool
}

// ForSubject returns the MAC/IP routes of one subject: its active holder's
// at PrefActive and its migration target's at PrefTarget, each only above
// the fence watermark and while its attachment is neither released nor
// suppressed. Superseded and fenced holders have none, nor has an epoch
// the MAC Mobility sequence number cannot carry (outside 0..2^32-1;
// Commit refuses one).
func ForSubject(st subject.SubjectState, atts map[string]Attachment) []Route {
	var out []Route
	add := func(id string, epoch int64, pref uint32) {
		a, ok := atts[id]
		if id == "" || !ok || a.Released || a.Suppressed || epoch <= st.FencedUpTo || a.Epoch != epoch ||
			epoch < 0 || epoch > math.MaxUint32 {
			return
		}
		out = append(out, Route{Kind: MACIP, VNI: a.VNI, Node: a.Node, MAC: a.MAC, IP: a.IP, LocalPref: pref, Epoch: uint32(a.Epoch)})
	}
	add(st.ActiveID, st.Active, PrefActive)
	add(st.TargetID, st.Target, PrefTarget)
	return out
}

// Fabric returns every route to originate for the MAC/IP routes given: one
// per key (the better on a collision: two subjects' holders on one node
// with one MAC and IP), and an IMET route for every (VNI, node) that has
// one.
func Fabric(macip []Route) []Route {
	byKey := map[string]Route{}
	for _, r := range macip {
		if old, ok := byKey[r.Key()]; !ok || Better(r, old) {
			byKey[r.Key()] = r
		}
		imet := Route{Kind: IMET, VNI: r.VNI, Node: r.Node}
		byKey[imet.Key()] = imet
	}
	out := make([]Route, 0, len(byKey))
	for _, r := range byKey {
		out = append(out, r)
	}
	return Sorted(out)
}
