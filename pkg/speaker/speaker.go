// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package speaker is a fabric speaker: a GoBGP server that peers iBGP with
// the route reflectors over L2VPN-EVPN, with graceful restart. Start
// starts it without sessions and Connect adds the reflectors. The backend
// originates its routes through Sync, before it connects; a host agent only
// receives, through View, Synced and Watch.
package speaker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/apiutil"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
	"github.com/osrg/gobgp/v4/pkg/server"

	"github.com/ectobase/ectobase-provider-evpn/pkg/routes"
	"github.com/ectobase/ectobase-provider-evpn/pkg/rr"
)

// deferralTime (seconds) is how long after Connect a restarting speaker waits for
// the End-of-RIB of every reflector before it sends its routes. RFC 4724 has it
// wait so that it chooses its routes with a full view; this one takes no route from
// anyone, so the wait only keeps the reflectors' stale routes while the sessions
// come up. Short, as one reflector that is down makes it last this long, and the
// others drop the previous leader's routes meanwhile. GoBGP's default is 360.
const deferralTime = 5

// Config configures a speaker.
type Config struct {
	// ASN is the fabric's AS. Default rr.DefaultASN.
	ASN uint32
	// RouterID is the speaker's BGP identifier: unique in the fabric.
	// Required.
	RouterID string
	// LocalAddress is the source address of its sessions; "" lets the
	// kernel choose.
	LocalAddress string
	// RRs are the route reflectors, host or host:port (default port
	// rr.DefaultPort). Required.
	RRs []string
	// GracefulRestartTime (seconds) it advertises. Default
	// rr.DefaultGracefulRestartTime.
	GracefulRestartTime uint32
	// Restarting: it comes back from a restart (the backend after a
	// restart or a leader change); it marks its sessions restarting, so the
	// reflectors keep its routes until its End-of-RIB. GoBGP sets the
	// Forwarding State bit with the Restart State bit only, and without it a
	// reflector drops the previous process's routes as soon as the session is
	// up (RFC 4724, 4.2), before the new ones are there.
	//
	// The bit has a price: a reflector that has just started itself does not
	// wait for a peer that has it set (RFC 4724, 4.1), and sends its End-of-RIB
	// before it has the routes.
	Restarting bool
	// OriginateOnly: it imports nothing its peers send (an import policy
	// that rejects every route), so its RIB holds only its own routes: the
	// backend's. GoBGP's MAC Mobility check (Sync) then never compares a
	// route with another originator's, such as the previous leader's.
	OriginateOnly bool
	// ReceiveOnly: it originates nothing (an export policy that rejects
	// every route, and Sync refuses): a host agent's.
	ReceiveOnly bool
	// Password, when set, authenticates every session with TCP-MD5 (RFC
	// 2385): the reflector and every speaker need the same one.
	Password string
	// TTLSecurityHops, when not 0, turns on GTSM (RFC 5082): it sends with
	// TTL 255 and takes only packets that crossed at most this many hops
	// (1: directly connected). Its peers must use it too.
	TTLSecurityHops uint8
	// HoldTime and KeepaliveInterval (seconds); 0: GoBGP's 90 and 30.
	HoldTime, KeepaliveInterval uint64
	Log                         *slog.Logger
}

// Speaker is a running fabric speaker.
type Speaker struct {
	s           *server.BgpServer
	receiveOnly bool
	asn         uint32
	// peers are the route reflectors Connect adds.
	peers []*api.Peer

	mu sync.Mutex
	// announced are the routes it originates, by key, with the uuid GoBGP
	// gave each: a route is withdrawn by its uuid (Sync).
	announced map[string]announced
}

type announced struct {
	route routes.Route
	uuid  uuid.UUID
}

// Start starts a speaker without any session: Sync may give it its routes
// before Connect adds the route reflectors as peers. A restarted backend
// must originate all its routes before it connects: a reflector keeps the
// previous backend's routes only until the new one's End-of-RIB, which
// GoBGP sends as soon as the sessions are up and the reflectors' End-of-RIBs
// arrived (or after deferralTime), with whatever routes the speaker has then.
func Start(ctx context.Context, cfg Config) (*Speaker, error) {
	if cfg.RouterID == "" || len(cfg.RRs) == 0 {
		return nil, fmt.Errorf("speaker: RouterID and RRs are required")
	}
	if cfg.OriginateOnly && cfg.ReceiveOnly {
		return nil, fmt.Errorf("speaker: OriginateOnly and ReceiveOnly exclude each other")
	}
	if cfg.ASN == 0 {
		cfg.ASN = rr.DefaultASN
	}
	if cfg.GracefulRestartTime == 0 {
		cfg.GracefulRestartTime = rr.DefaultGracefulRestartTime
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	var peers []*api.Peer
	for _, addr := range cfg.RRs {
		host, port, err := splitHostPort(addr)
		if err != nil {
			return nil, err
		}
		peers = append(peers, &api.Peer{
			Conf:            &api.PeerConf{NeighborAddress: host, PeerAsn: cfg.ASN, AuthPassword: cfg.Password},
			TtlSecurity:     rr.TTLSecurity(cfg.TTLSecurityHops),
			Transport:       &api.Transport{LocalAddress: cfg.LocalAddress, RemotePort: port},
			AfiSafis:        afiSafis(cfg),
			GracefulRestart: &api.GracefulRestart{Enabled: true, RestartTime: cfg.GracefulRestartTime, LocalRestarting: cfg.Restarting, DeferralTime: deferralTime},
			Timers:          &api.Timers{Config: &api.TimersConfig{ConnectRetry: 1, HoldTime: cfg.HoldTime, KeepaliveInterval: cfg.KeepaliveInterval}},
			ApplyPolicy:     applyPolicy(cfg),
		})
	}
	s := server.NewBgpServer(server.LoggerOption(cfg.Log, nil))
	go s.Serve()
	if err := s.StartBgp(ctx, &api.StartBgpRequest{Global: &api.Global{Asn: cfg.ASN, RouterId: cfg.RouterID, ListenPort: -1}}); err != nil {
		s.Stop()
		return nil, fmt.Errorf("speaker: starting BGP: %w", err)
	}
	return &Speaker{s: s, asn: cfg.ASN, receiveOnly: cfg.ReceiveOnly, peers: peers, announced: map[string]announced{}}, nil
}

// Connect adds the route reflectors as peers: the sessions come up, and
// the speaker sends its routes and its End-of-RIB. Call it once, after the
// first Sync of a speaker that originates.
func (sp *Speaker) Connect(ctx context.Context) error {
	for _, p := range sp.peers {
		if err := sp.s.AddPeer(ctx, &api.AddPeerRequest{Peer: p}); err != nil {
			return fmt.Errorf("speaker: route reflector %s: %w", p.GetConf().GetNeighborAddress(), err)
		}
	}
	return nil
}

// afiSafis is the family of a speaker's sessions. One that originates takes every
// path a reflector has of a route (ADD-PATH), for FromOthers.
func afiSafis(cfg Config) []*api.AfiSafi {
	f := rr.AfiSafis()
	if !cfg.ReceiveOnly {
		f[0].AddPaths = &api.AddPaths{Config: &api.AddPathsConfig{Receive: true}}
	}
	return f
}

// applyPolicy is the policy of a speaker's sessions: reject everything
// received (OriginateOnly) or everything sent (ReceiveOnly); nil: accept.
func applyPolicy(cfg Config) *api.ApplyPolicy {
	reject := &api.PolicyAssignment{DefaultAction: api.RouteAction_ROUTE_ACTION_REJECT}
	switch {
	case cfg.OriginateOnly:
		return &api.ApplyPolicy{ImportPolicy: reject}
	case cfg.ReceiveOnly:
		return &api.ApplyPolicy{ExportPolicy: reject}
	}
	return nil
}

func splitHostPort(addr string) (string, uint32, error) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		if net.ParseIP(addr) == nil {
			return "", 0, fmt.Errorf("speaker: route reflector %q is not an IP address or IP:port", addr)
		}
		return addr, rr.DefaultPort, nil
	}
	port, err := strconv.ParseUint(p, 10, 16)
	if err != nil || net.ParseIP(host) == nil {
		return "", 0, fmt.Errorf("speaker: route reflector %q is not an IP address or IP:port", addr)
	}
	return host, uint32(port), nil
}

// Sync makes the speaker originate exactly desired, as far as GoBGP lets
// it:
//   - first it withdraws, by uuid, every route no longer desired (a
//     withdrawal by uuid skips GoBGP's MAC Mobility check);
//   - then it adds new and changed routes by ascending epoch; unchanged
//     ones are not touched (re-adding one below a newer epoch of its MAC
//     would fail).
//
// GoBGP refuses a MAC/IP route whose MAC Mobility sequence number is below
// that of any path of its MAC and route target in its RIB, received paths
// included (another originator's: the previous leader's after a failover).
// A refused add is skipped: the other routes are added all the same, and
// the error returned names every refused route. Announced tells what the
// speaker holds.
func (sp *Speaker) Sync(ctx context.Context, desired []routes.Route) error {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.apply(desired, slices.Sorted(maps.Keys(sp.announced)))
}

// Update is Sync for some routes only: it originates desired (added or
// changed, as Sync does) and withdraws the routes of the keys in
// withdraw that desired has not. Every other route stays as it is.
func (sp *Speaker) Update(ctx context.Context, desired []routes.Route, withdraw []string) error {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.apply(desired, slices.Sorted(slices.Values(withdraw)))
}

// Holds returns the route of key the speaker originates.
func (sp *Speaker) Holds(key string) (routes.Route, bool) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	a, ok := sp.announced[key]
	return a.route, ok
}

// apply withdraws the announced routes of the keys in stale that desired
// has not, then adds desired. Called with mu held.
func (sp *Speaker) apply(desired []routes.Route, stale []string) error {
	if sp.receiveOnly {
		return errors.New("speaker: a receive-only speaker originates nothing")
	}
	want := make(map[string]routes.Route, len(desired))
	for _, r := range desired {
		want[r.Key()] = r
	}
	var errs []error
	for _, k := range stale {
		if _, ok := want[k]; ok {
			continue
		}
		if _, ok := sp.announced[k]; !ok {
			continue
		}
		if err := sp.s.DeletePath(apiutil.DeletePathRequest{UUIDs: []uuid.UUID{sp.announced[k].uuid}}); err != nil {
			errs = append(errs, fmt.Errorf("speaker: withdrawing %s: %w", k, err))
			continue
		}
		delete(sp.announced, k)
	}
	for _, r := range routes.Sorted(desired) {
		if a, ok := sp.announced[r.Key()]; ok && a.route == r {
			continue
		}
		p, err := r.Path(sp.asn)
		if err != nil {
			errs = append(errs, fmt.Errorf("speaker: %s: %w", r.Key(), err))
			continue
		}
		resp, err := sp.s.AddPath(apiutil.AddPathRequest{Paths: []*apiutil.Path{p}})
		if err == nil && len(resp) == 1 {
			err = resp[0].Error
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("speaker: adding %s: %w", r.Key(), err))
			continue
		}
		sp.announced[r.Key()] = announced{route: r, uuid: resp[0].UUID}
	}
	return errors.Join(errs...)
}

// Announced returns the routes the speaker originates.
func (sp *Speaker) Announced() []routes.Route {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	out := make([]routes.Route, 0, len(sp.announced))
	for _, a := range sp.announced {
		out = append(out, a.route)
	}
	return routes.Sorted(out)
}

// ErrSessionChanged: a session with a reflector began or ended while the routes
// were read. What was read may lack routes that nobody withdrew; ask again.
var ErrSessionChanged = errors.New("speaker: a reflector's session changed meanwhile")

// View returns the fabric's routes the speaker received, and whether that is
// all of them (Synced): the best path of each destination, parsed; paths that
// are not the fabric's are left out. While some reflector keeps the speaker
// synced, stale paths (kept from a reflector whose session went down, for its
// graceful-restart time) are ignored: a destination is the first path of it that
// is not stale, and one with stale paths only is gone, so a route that a synced
// reflector withdrew does not linger as a dead reflector's copy.
//
// A route is missing from a synced view only if a synced reflector does not have
// it. When a session ends, GoBGP marks its routes stale, or drops them, and only
// then takes back that it is synced. It does so while it answers no ListPeer, so
// if the synced sessions are the same before and after the routes were read,
// none ended in between; else View fails with ErrSessionChanged.
func (sp *Speaker) View(ctx context.Context) (rs []routes.Route, synced bool, err error) {
	before, err := sp.synced(ctx)
	if err != nil {
		return nil, false, err
	}
	synced = len(before) > 0
	err = sp.s.ListPath(apiutil.ListPathRequest{TableType: api.TableType_TABLE_TYPE_GLOBAL, Family: bgp.RF_EVPN}, func(_ bgp.NLRI, paths []*apiutil.Path) {
		for _, p := range paths {
			if synced && p.Stale || !synced && !p.Best {
				continue
			}
			if r, ok := routes.Parse(p, sp.asn); ok {
				rs = append(rs, r)
			}
			break
		}
	})
	if err != nil {
		return nil, false, err
	}
	if after, err := sp.synced(ctx); err != nil {
		return nil, false, err
	} else if !maps.Equal(before, after) {
		return nil, false, ErrSessionChanged
	}
	return routes.Sorted(rs), synced, nil
}

// Routes is View without whether it is all.
func (sp *Speaker) Routes(ctx context.Context) ([]routes.Route, error) {
	rs, _, err := sp.View(ctx)
	return rs, err
}

// Synced reports whether the speaker holds a full view of the fabric: a
// session to some route reflector is established and has delivered its
// End-of-RIB. A reflector sends its End-of-RIB only once its originators
// (the backends) sent theirs, or its deferral time ran out (rr.Config). It does
// not wait for one that restarts itself (Config.Restarting).
func (sp *Speaker) Synced(ctx context.Context) (bool, error) {
	s, err := sp.synced(ctx)
	return len(s) > 0, err
}

// synced returns the sessions that make the speaker synced, by the reflector's
// address.
func (sp *Speaker) synced(ctx context.Context) (map[string]session, error) {
	s := map[string]session{}
	err := sp.s.ListPeer(ctx, &api.ListPeerRequest{}, func(p *api.Peer) {
		if p.GetState().GetSessionState() != api.PeerState_SESSION_STATE_ESTABLISHED {
			return
		}
		for _, a := range p.GetAfiSafis() {
			if a.GetMpGracefulRestart().GetState().GetEndOfRibReceived() {
				s[p.GetConf().GetNeighborAddress()] = sessionOf(p)
			}
		}
	})
	return s, err
}

// session tells an established session from every other of the same reflector.
type session struct {
	// up is when it came up, in seconds.
	up time.Time
	// flops counts the reflector's sessions that lasted less than 30 s, so it
	// differs between two that came up in the same second.
	flops uint32
}

func sessionOf(p *api.Peer) session {
	return session{up: p.GetTimers().GetState().GetUptime().AsTime(), flops: p.GetState().GetFlops()}
}

// Connected reports whether a session to some route reflector is
// established: what the speaker originates reaches the fabric.
func (sp *Speaker) Connected(ctx context.Context) (bool, error) {
	connected := false
	err := sp.s.ListPeer(ctx, &api.ListPeerRequest{}, func(p *api.Peer) {
		connected = connected || p.GetState().GetSessionState() == api.PeerState_SESSION_STATE_ESTABLISHED
	})
	return connected, err
}

// ErrNoReflector: no session to a route reflector is established.
var ErrNoReflector = errors.New("speaker: no route reflector is connected")

// FromOthers returns the fabric's routes that the connected route reflectors
// have from other originators: a previous leader's, kept for its
// graceful-restart time. A reflector shows them beside the speaker's own, so
// they are seen before the speaker withdraws its own, not after.
//
// It fails with ErrNoReflector if no reflector is connected, and if one that is
// cannot say yet: it has not sent its End-of-RIB, the speaker has not sent its
// own routes and End-of-RIB yet (which end what the reflector kept of a previous
// process at this address), or the session has no ADD-PATH, where a route of the
// speaker's own could hide another's (an older reflector, or one that does not list
// the speaker as an originator).
func (sp *Speaker) FromOthers(ctx context.Context) ([]routes.Route, error) {
	before, err := sp.sessions(ctx)
	if err != nil {
		return nil, err
	}
	var out []routes.Route
	for addr := range before {
		// Adj-RIB-In: what the session has, taken or not (OriginateOnly).
		err := sp.s.ListPath(apiutil.ListPathRequest{TableType: api.TableType_TABLE_TYPE_ADJ_IN, Name: addr, Family: bgp.RF_EVPN}, func(_ bgp.NLRI, paths []*apiutil.Path) {
			for _, p := range paths {
				if r, ok := routes.Parse(p, sp.asn); ok {
					out = append(out, r)
				}
			}
		})
		if err != nil {
			return nil, fmt.Errorf("speaker: the routes of reflector %s: %w", addr, err)
		}
	}
	// The same sessions throughout: a new one starts with no routes.
	if after, err := sp.sessions(ctx); err != nil {
		return nil, err
	} else if !maps.Equal(before, after) {
		return nil, ErrSessionChanged
	}
	return out, nil
}

// sessions returns the established sessions by the reflector's address, or why
// what one of them shows is not all (FromOthers).
func (sp *Speaker) sessions(ctx context.Context) (map[string]session, error) {
	up := map[string]session{}
	var errs []error
	err := sp.s.ListPeer(ctx, &api.ListPeerRequest{}, func(p *api.Peer) {
		if p.GetState().GetSessionState() != api.PeerState_SESSION_STATE_ESTABLISHED {
			return
		}
		addr := p.GetConf().GetNeighborAddress()
		up[addr] = sessionOf(p)
		for _, a := range p.GetAfiSafis() {
			switch {
			case !sendsAllPaths(p):
				errs = append(errs, fmt.Errorf("speaker: reflector %s has no ADD-PATH for this speaker: it is an older one, or does not list the speaker as an originator", addr))
			case !a.GetMpGracefulRestart().GetState().GetEndOfRibReceived():
				errs = append(errs, fmt.Errorf("speaker: reflector %s has not sent its End-of-RIB yet", addr))
			case p.GetGracefulRestart().GetLocalRestarting():
				errs = append(errs, fmt.Errorf("speaker: this speaker has not sent reflector %s its routes yet", addr))
			}
		}
	})
	if err = errors.Join(append(errs, err)...); err != nil {
		return nil, err
	}
	if len(up) == 0 {
		return nil, ErrNoReflector
	}
	return up, nil
}

// sendsAllPaths reports whether p, a reflector, said when the session came up that it
// sends every path (ADD-PATH) of the fabric's one family.
func sendsAllPaths(p *api.Peer) bool {
	for _, c := range p.GetState().GetRemoteCap() {
		for _, t := range c.GetAddPath().GetTuples() {
			if t.GetMode()&api.AddPathCapabilityTuple_MODE_SEND != 0 {
				return true
			}
		}
	}
	return false
}

// Watch calls fn after every change of the best paths and of a session's
// state, until ctx is done. fn must not block.
func (sp *Speaker) Watch(ctx context.Context, fn func()) error {
	return sp.s.WatchEvent(ctx, server.WatchEventMessageCallbacks{
		OnBestPath:   func([]*apiutil.Path, time.Time) { fn() },
		OnPeerUpdate: func(*apiutil.WatchEventMessage_PeerEvent, time.Time) { fn() },
	}, server.WatchBestPath(false), server.WatchPeer())
}

// Abandon stops the speaker as a process exit would: its sessions drop
// without a NOTIFICATION, and its peers keep its routes for the
// graceful-restart time it advertised (until a restarted speaker sends its
// End-of-RIB). The controller abandons its speaker when it ends, or
// when another replica leads after it.
func (sp *Speaker) Abandon() {
	_ = sp.s.StopBgp(context.Background(), &api.StopBgpRequest{AllowGracefulRestart: true})
	sp.s.Stop()
}

// Freeze leaves the sessions as they are, with every route they were sent, and
// gives no route to a new one: whoever comes back after a break may have missed
// that another leader withdrew them. The End-of-RIB of the new session ends what
// the reflector kept of the old one.
func (sp *Speaker) Freeze(ctx context.Context) error {
	for _, p := range sp.peers {
		if err := sp.s.SetPolicyAssignment(ctx, &api.SetPolicyAssignmentRequest{Assignment: &api.PolicyAssignment{
			Name: p.GetConf().GetNeighborAddress(), Direction: api.PolicyDirection_POLICY_DIRECTION_EXPORT, DefaultAction: api.RouteAction_ROUTE_ACTION_REJECT,
		}}); err != nil {
			return fmt.Errorf("speaker: freezing the session with route reflector %s: %w", p.GetConf().GetNeighborAddress(), err)
		}
	}
	return nil
}

// Close stops the speaker. It sends its peers a NOTIFICATION: they drop
// its routes at once. A process that wants them kept for the restart time
// abandons it (Abandon) or exits without calling Close.
func (sp *Speaker) Close() {
	_ = sp.s.StopBgp(context.Background(), &api.StopBgpRequest{})
	sp.s.Stop()
}
