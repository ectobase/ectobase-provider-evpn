// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fabric

import (
	"context"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// ReasonNoHostAddress is the reason of a host that is not ready because it
// reports no IPv4 address: nothing says which VTEP is its, so no Commit there
// could be accepted.
const ReasonNoHostAddress = "NoHostAddress"

// AssessHosts says of each host whether the fabric can serve it now:
//   - no route reflector is connected: no host is (ProviderUnavailable).
//     Nothing committed or withdrawn reaches the fabric; what the reflectors
//     and agents hold stays, and so do the running attachments;
//   - it has no IPv4 address (NoHostAddress).
//
// It says nothing of the host's own agent: core learns of that from the
// host. The exclusion guarantee is that a fenced attachment never gets a route
// again. It is in doubt while a stored subject cannot be decoded: what that one
// fences is unknown.
//
// The hosts it is asked about are those a Commit of the same caller may name
// (checkHost). A cell learns nothing of what is not its own: which stored
// subjects cannot be decoded is central's to know.
func (b *Backend) AssessHosts(ctx context.Context, req *networkruntimev1alpha1.AssessHostsRequest) (*networkruntimev1alpha1.AssessHostsResponse, error) {
	connected, err := b.cfg.Originator.Connected(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading the speaker's sessions: %v", err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.leading(); err != nil {
		return nil, status.Errorf(codes.Unavailable, "%v", err)
	}
	var incidents []*corev1alpha1.ProviderIncident
	unread, cell := b.unreadable, req.GetCellUid() != ""
	if cell && len(unread) > 0 {
		unread = []string{"subject"}
	}
	for _, name := range unread {
		incidents = append(incidents, &corev1alpha1.ProviderIncident{Id: "undecodable-" + name, Scope: string(runtimev1alpha1.IncidentScopeProvider)})
	}
	resp := &networkruntimev1alpha1.AssessHostsResponse{}
	table := hostTable{addresses: map[string][]string{}, uids: map[string]string{}}
	b.hosts[req.GetCellUid()] = table
	for _, h := range req.GetHosts() {
		addrs := slices.Sorted(maps.Keys(canonical(h.GetAddresses())))
		table.addresses[h.GetHost().GetUid()], table.uids[h.GetHost().GetName()] = addrs, h.GetHost().GetUid()
		r := &corev1alpha1.HostReadiness{Host: h.GetHost(), ExclusionGuarantee: true, FenceIntegrityHealthy: len(incidents) == 0, Incidents: incidents}
		r.Ready, r.ReadyReason, r.Message = readiness(addrs, connected)
		switch {
		case len(incidents) == 0:
		case cell:
			r.Message = strings.TrimPrefix(r.Message+"; the provider cannot decode everything it stored, so what that fences is unknown: central's operators see what", "; ")
		default:
			r.Message = strings.TrimPrefix(fmt.Sprintf("%s; %d stored FabricSubject(s) cannot be decoded, so what they fence is unknown: %s", r.Message, len(b.unreadable), strings.Join(b.unreadable, ", ")), "; ")
		}
		resp.Hosts = append(resp.Hosts, r)
	}
	return resp, nil
}

// readiness says whether the fabric can serve a host at addrs.
func readiness(addrs []string, connected bool) (ready bool, reason, message string) {
	switch {
	case !connected:
		return false, runtimev1alpha1.ReasonProviderUnavailable, "no route reflector is connected: no route is announced or withdrawn"
	case !slices.ContainsFunc(addrs, func(a string) bool { return netip.MustParseAddr(a).Is4() }):
		return false, ReasonNoHostAddress, "the host reports no IPv4 address, so none is its VTEP: the computelet's --storage-address must list the VTEP address"
	}
	return true, "", ""
}

// hostTable are the hosts of one AssessHosts.
type hostTable struct {
	// addresses are each host's, by its UID, in canonical form.
	addresses map[string][]string
	// uids are the hosts' UIDs by name.
	uids map[string]string
}

// checkHost refuses a new attachment on a VTEP that is not its host's: an
// address the host's computelet does not report (--storage-address) may be
// another host's. That holds only as far as the host's own word does, which its
// addresses are. The host is
// looked for among those assessed for the caller: of a cell those are its
// own, and their addresses in its ranges (core), so a cell originates no
// route from another's host. Central's Commit that names no host is not
// checked. Called with mu held.
func (b *Backend) checkHost(c caller, h *corev1alpha1.HostIncarnation, vtep string) error {
	if h.GetUid() == "" && !c.cell() {
		return nil
	}
	table := b.hosts[c.ref.GetCellUid()]
	if uid, ok := table.uids[h.GetName()]; ok && c.cell() && uid != h.GetUid() {
		return eristatus.New(codes.FailedPrecondition, eristatus.ReasonStaleHostIncarnation, "host %s is incarnation %s now, not %s", h.GetName(), uid, h.GetUid())
	} else if !ok && c.cell() {
		return status.Errorf(codes.Unavailable, "host %s was not assessed yet: its addresses are unknown", h.GetName())
	}
	addrs, ok := table.addresses[h.GetUid()]
	if !ok {
		return status.Errorf(codes.Unavailable, "host %s was not assessed yet: its addresses are unknown", h.GetName())
	}
	if !slices.Contains(addrs, vtep) {
		return eristatus.Conflict("the binding's VTEP %s is none of the addresses of host %s (%s): the computelet's --storage-address must list the VTEP address", vtep, h.GetName(), strings.Join(addrs, ", "))
	}
	return nil
}

// canonical returns the IP addresses among addrs, as attachments name
// their nodes.
func canonical(addrs []string) map[string]bool {
	out := map[string]bool{}
	for _, a := range addrs {
		if ip, err := netip.ParseAddr(a); err == nil {
			out[ip.Unmap().String()] = true
		}
	}
	return out
}

// objectNames returns the FabricSubjects that err says cannot be decoded.
func objectNames(err error) []string {
	var names []string
	for _, d := range undecodable(err) {
		names = append(names, d.Name)
	}
	slices.Sort(names)
	return names
}
