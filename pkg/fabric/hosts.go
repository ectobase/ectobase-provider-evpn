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
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
)

// ReasonNoHostAddress is the reason of a host that is not ready because it
// reports no IPv4 address: nothing says which VTEP is its, so a Fence could
// not cut it off.
const ReasonNoHostAddress = "NoHostAddress"

// AssessHosts says of each host whether the fabric can serve it now:
//   - an address fence cuts off one of its addresses: not ready
//     (OutstandingHostFence). What is committed there is not originated;
//   - no route reflector is connected: no host is (ProviderUnavailable).
//     Nothing committed or withdrawn reaches the fabric; what the reflectors
//     and agents hold stays, and so do the running attachments;
//   - it has no IPv4 address (NoHostAddress).
//
// It says nothing of the host's own agent: core learns of that from the
// host. The exclusion guarantee is that an address fence stands until its
// Machines recovered elsewhere, the host is seen alive, or
// Config.AddressFenceDuration ended it. It is in doubt while a stored
// subject cannot be decoded: the fences in it are not enforced.
//
// The hosts it is asked about are those a Commit may name (checkHost).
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
	for _, name := range b.unreadable {
		incidents = append(incidents, &corev1alpha1.ProviderIncident{Id: "undecodable-" + name, Scope: string(runtimev1alpha1.IncidentScopeProvider)})
	}
	resp := &networkruntimev1alpha1.AssessHostsResponse{}
	b.hosts = make(map[string][]string, len(req.GetHosts()))
	for _, h := range req.GetHosts() {
		addrs := canonical(h.GetAddresses())
		b.hosts[h.GetHost().GetUid()] = slices.Sorted(maps.Keys(addrs))
		r := &corev1alpha1.HostReadiness{Host: h.GetHost(), ExclusionGuarantee: true, FenceIntegrityHealthy: len(incidents) == 0, Incidents: incidents}
		r.Ready, r.ReadyReason, r.Message = b.assess(b.hosts[h.GetHost().GetUid()], connected)
		if len(incidents) > 0 {
			r.Message = strings.TrimPrefix(fmt.Sprintf("%s; %d stored FabricSubject(s) cannot be decoded, nor the address fences in them: %s", r.Message, len(b.unreadable), strings.Join(b.unreadable, ", ")), "; ")
		}
		resp.Hosts = append(resp.Hosts, r)
	}
	return resp, nil
}

// assess is AssessHosts of one host, at addrs. Called with mu held.
func (b *Backend) assess(addrs []string, connected bool) (ready bool, reason, message string) {
	for _, a := range addrs {
		if by := slices.Sorted(maps.Keys(b.x.fenced[a])); len(by) > 0 {
			until := time.Time{}
			for _, k := range by {
				if t := b.x.subjects[k].AddressFences[a].Since.Add(b.cfg.AddressFenceDuration); t.After(until) {
					until = t
				}
			}
			return false, runtimev1alpha1.ReasonOutstandingHostFence, fmt.Sprintf("an address fence cuts off %s, until the %d fenced interface(s) recovered on another host, %s at the latest",
				a, len(by), until.UTC().Format(time.RFC3339))
		}
	}
	switch {
	case !connected:
		return false, runtimev1alpha1.ReasonProviderUnavailable, "no route reflector is connected: no route is announced or withdrawn"
	case !slices.ContainsFunc(addrs, func(a string) bool { return netip.MustParseAddr(a).Is4() }):
		return false, ReasonNoHostAddress, "the host reports no IPv4 address, so none is its VTEP: the computelet's --storage-address must list the VTEP address"
	}
	return true, "", ""
}

// checkHost refuses a new attachment on a VTEP that is not its host's: an
// address the host's computelet does not report (--storage-address) is
// another host's, or one no Fence of this host would name. That holds only
// as far as the host's own word does, which its addresses are. A Commit
// that names no host is not checked. Called with mu held.
func (b *Backend) checkHost(h *corev1alpha1.HostIncarnation, vtep string) error {
	if h.GetUid() == "" {
		return nil
	}
	addrs, ok := b.hosts[h.GetUid()]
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
