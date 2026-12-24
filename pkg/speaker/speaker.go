// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package speaker is a fabric speaker: a GoBGP server that peers iBGP with
// the route reflectors over L2VPN-EVPN, with graceful restart. Start
// starts it without sessions and Connect adds the reflectors. The backend
// originates its routes through Sync, before it connects; a host agent only
// receives, through Routes, Synced and Watch.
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
	// reflectors keep its routes until its End-of-RIB.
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
			AfiSafis:        rr.AfiSafis(),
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

// Routes returns the fabric's routes the speaker received: the best path
// of each destination, parsed; paths that are not the fabric's are left
// out. While some reflector keeps the speaker synced, stale paths (kept
// from a reflector whose session went down, for its graceful-restart
// time) are ignored: a destination is the first path of it that is not
// stale, and one with stale paths only is gone, so a route that a synced
// reflector withdrew does not linger as a dead reflector's copy.
func (sp *Speaker) Routes(ctx context.Context) ([]routes.Route, error) {
	synced, err := sp.Synced(ctx)
	if err != nil {
		return nil, err
	}
	var out []routes.Route
	err = sp.s.ListPath(apiutil.ListPathRequest{TableType: api.TableType_TABLE_TYPE_GLOBAL, Family: bgp.RF_EVPN}, func(_ bgp.NLRI, paths []*apiutil.Path) {
		for _, p := range paths {
			if synced && p.Stale || !synced && !p.Best {
				continue
			}
			if r, ok := routes.Parse(p, sp.asn); ok {
				out = append(out, r)
			}
			break
		}
	})
	if err != nil {
		return nil, err
	}
	return routes.Sorted(out), nil
}

// Synced reports whether the speaker holds a full view of the fabric: a
// session to some route reflector is established and has delivered its
// End-of-RIB. A reflector sends its End-of-RIB only once its originators
// (the backends) sent theirs, or its deferral time ran out (rr.Config).
func (sp *Speaker) Synced(ctx context.Context) (bool, error) {
	synced := false
	err := sp.s.ListPeer(ctx, &api.ListPeerRequest{}, func(p *api.Peer) {
		if p.GetState().GetSessionState() != api.PeerState_SESSION_STATE_ESTABLISHED {
			return
		}
		for _, a := range p.GetAfiSafis() {
			if a.GetMpGracefulRestart().GetState().GetEndOfRibReceived() {
				synced = true
			}
		}
	})
	return synced, err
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
// End-of-RIB). The controller abandons its speaker when it loses its
// leadership.
func (sp *Speaker) Abandon() {
	_ = sp.s.StopBgp(context.Background(), &api.StopBgpRequest{AllowGracefulRestart: true})
	sp.s.Stop()
}

// Close stops the speaker. It sends its peers a NOTIFICATION: they drop
// its routes at once. A process that wants them kept for the restart time
// abandons it (Abandon) or exits without calling Close.
func (sp *Speaker) Close() {
	_ = sp.s.StopBgp(context.Background(), &api.StopBgpRequest{})
	sp.s.Stop()
}
