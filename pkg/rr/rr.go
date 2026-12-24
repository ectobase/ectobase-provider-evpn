// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package rr is the fabric's route reflector: a GoBGP speaker with the
// L2VPN-EVPN family that reflects the originators' routes to every peer.
// Every peer in its client ranges is a route-reflector client (dynamic
// neighbours) whose own routes are rejected: hosts originate nothing. The
// backends that originate the routes (Config.Originators) are static,
// passive neighbours. Sessions can be authenticated (TCP-MD5: the
// clients with Config.Password, the originators with their own
// Config.OriginatorPassword) and limited to nearby peers (GTSM,
// Config.TTLSecurityHops). Graceful restart is on both ways:
//   - as a helper, it keeps a restarting client's routes for the client's
//     restart time;
//   - it starts as a restarting speaker itself (LocalRestarting, with a
//     deferral time): it sends nobody anything, End-of-RIB included, until
//     every originator sent its End-of-RIB or the deferral time ran out.
//     GoBGP waits only for the peers it knows when it starts: a dynamic
//     neighbour exists once it connects, so without the originators as
//     static neighbours an agent that reconnected first would get an
//     End-of-RIB without the backend's routes (Decision 7).
//
// An originator gets every other originator's copy of each route (ADD-PATH, RFC
// 7911), not the best one alone: a new leader sees what its predecessor left here,
// also where its own route is the better one.
//
// The process that runs it exits without stopping the speaker (no
// NOTIFICATION): its clients see the session drop, and keep its routes.
package rr

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/netip"

	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/server"
)

// Defaults.
const (
	DefaultASN                 = 65000
	DefaultPort                = 179
	DefaultGracefulRestartTime = 120
	DefaultDeferralTime        = 30
	peerGroup                  = "clients"
)

// EVPN is the L2VPN-EVPN address family.
var EVPN = &api.Family{Afi: api.Family_AFI_L2VPN, Safi: api.Family_SAFI_EVPN}

// AfiSafis is the fabric's one family, with graceful restart.
func AfiSafis() []*api.AfiSafi {
	return []*api.AfiSafi{{
		Config:            &api.AfiSafiConfig{Family: EVPN, Enabled: true},
		MpGracefulRestart: &api.MpGracefulRestart{Config: &api.MpGracefulRestartConfig{Enabled: true}},
	}}
}

// TTLSecurity is the GTSM configuration of hops (nil: off): accept packets
// with a TTL of at least 256 minus hops.
func TTLSecurity(hops uint8) *api.TtlSecurity {
	if hops == 0 {
		return nil
	}
	return &api.TtlSecurity{Enabled: true, TtlMin: 256 - uint32(hops)}
}

// Config configures a route reflector.
type Config struct {
	// ASN is the fabric's AS (iBGP). Default DefaultASN.
	ASN uint32
	// RouterID is the reflector's BGP identifier and cluster id. Required.
	RouterID string
	// ListenAddresses and Port are where it accepts sessions. Defaults
	// all addresses and DefaultPort.
	ListenAddresses []string
	Port            int32
	// Clients are the prefixes its clients connect from. Required.
	Clients []netip.Prefix
	// Originators are the addresses the backends (the controller replicas)
	// connect from: static, passive neighbours, waited for after a start. At
	// most 255 (ADD-PATH's limit in GoBGP).
	// The ectobase-evpn-rr binary requires at least one.
	Originators []netip.Addr
	// GracefulRestartTime (seconds) is the restart time it advertises.
	// Default DefaultGracefulRestartTime.
	GracefulRestartTime uint32
	// DeferralTime (seconds) bounds how long, after a start, it waits for
	// its clients' End-of-RIB before it sends them routes. Default
	// DefaultDeferralTime.
	DeferralTime uint32
	// Password, when set, authenticates the clients' sessions with TCP-MD5
	// (RFC 2385): every client needs the same one.
	Password string
	// OriginatorPassword, when set, authenticates the originators'
	// sessions (TCP-MD5): the controller replicas need it, the clients
	// never learn it, so a client cannot pass for an originator. Separate
	// from Password; empty: the originators' sessions are not
	// authenticated.
	OriginatorPassword string
	// TTLSecurityHops, when not 0, turns on GTSM (RFC 5082): it sends with
	// TTL 255 and takes only packets that crossed at most this many hops
	// (1: directly connected). Its peers must use it too.
	TTLSecurityHops uint8
	// HoldTime and KeepaliveInterval (seconds); 0: GoBGP's 90 and 30.
	HoldTime, KeepaliveInterval uint64
	Log                         *slog.Logger
}

// RR is a running route reflector.
type RR struct {
	s *server.BgpServer
}

// Start starts a route reflector.
func Start(ctx context.Context, cfg Config) (*RR, error) {
	if cfg.RouterID == "" || len(cfg.Clients) == 0 {
		return nil, fmt.Errorf("rr: RouterID and Clients are required")
	}
	if len(cfg.Originators) > math.MaxUint8 {
		return nil, fmt.Errorf("rr: %d originators, want at most %d", len(cfg.Originators), math.MaxUint8)
	}
	if cfg.ASN == 0 {
		cfg.ASN = DefaultASN
	}
	if cfg.Port == 0 {
		cfg.Port = DefaultPort
	}
	if cfg.GracefulRestartTime == 0 {
		cfg.GracefulRestartTime = DefaultGracefulRestartTime
	}
	if cfg.DeferralTime == 0 {
		cfg.DeferralTime = DefaultDeferralTime
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	s := server.NewBgpServer(server.LoggerOption(cfg.Log, nil))
	go s.Serve()
	global := &api.Global{Asn: cfg.ASN, RouterId: cfg.RouterID, ListenPort: cfg.Port, ListenAddresses: cfg.ListenAddresses}
	if err := s.StartBgp(ctx, &api.StartBgpRequest{Global: global}); err != nil {
		s.Stop()
		return nil, fmt.Errorf("rr: starting BGP: %w", err)
	}
	pg := &api.PeerGroup{
		Conf: &api.PeerGroupConf{PeerGroupName: peerGroup, PeerAsn: cfg.ASN, AuthPassword: cfg.Password},
		// Clients (the hosts) originate nothing: whatever one sends is
		// rejected, so a compromised host cannot inject a route.
		ApplyPolicy:    &api.ApplyPolicy{ImportPolicy: &api.PolicyAssignment{DefaultAction: api.RouteAction_ROUTE_ACTION_REJECT}},
		TtlSecurity:    TTLSecurity(cfg.TTLSecurityHops),
		RouteReflector: &api.RouteReflector{RouteReflectorClient: true, RouteReflectorClusterId: cfg.RouterID},
		AfiSafis:       AfiSafis(),
		GracefulRestart: &api.GracefulRestart{
			Enabled: true, RestartTime: cfg.GracefulRestartTime,
			LocalRestarting: true, DeferralTime: cfg.DeferralTime,
		},
	}
	if cfg.HoldTime > 0 {
		pg.Timers = &api.Timers{Config: &api.TimersConfig{HoldTime: cfg.HoldTime, KeepaliveInterval: cfg.KeepaliveInterval}}
	}
	if err := s.AddPeerGroup(ctx, &api.AddPeerGroupRequest{PeerGroup: pg}); err != nil {
		s.Stop()
		return nil, fmt.Errorf("rr: the client peer group: %w", err)
	}
	// All of them: a destination has one path of each originator at most, as
	// nobody else's are taken.
	toOriginators := AfiSafis()
	toOriginators[0].AddPaths = &api.AddPaths{Config: &api.AddPathsConfig{SendMax: uint32(len(cfg.Originators))}}
	for _, a := range cfg.Originators {
		peer := &api.Peer{
			Conf:            &api.PeerConf{NeighborAddress: a.String(), PeerAsn: cfg.ASN, AuthPassword: cfg.OriginatorPassword},
			TtlSecurity:     pg.TtlSecurity,
			Transport:       &api.Transport{PassiveMode: true},
			RouteReflector:  pg.RouteReflector,
			AfiSafis:        toOriginators,
			GracefulRestart: pg.GracefulRestart,
			Timers:          pg.Timers,
		}
		if err := s.AddPeer(ctx, &api.AddPeerRequest{Peer: peer}); err != nil {
			s.Stop()
			return nil, fmt.Errorf("rr: originator %s: %w", a, err)
		}
	}
	for _, p := range cfg.Clients {
		if err := s.AddDynamicNeighbor(ctx, &api.AddDynamicNeighborRequest{DynamicNeighbor: &api.DynamicNeighbor{Prefix: p.String(), PeerGroup: peerGroup}}); err != nil {
			s.Stop()
			return nil, fmt.Errorf("rr: client range %s: %w", p, err)
		}
	}
	return &RR{s: s}, nil
}

// Established returns how many clients have an established session.
func (r *RR) Established(ctx context.Context) (int, error) {
	n := 0
	err := r.s.ListPeer(ctx, &api.ListPeerRequest{}, func(p *api.Peer) {
		if p.GetState().GetSessionState() == api.PeerState_SESSION_STATE_ESTABLISHED {
			n++
		}
	})
	return n, err
}

// Stop stops the reflector, telling its clients (a NOTIFICATION each):
// they drop its routes at once. For tests; the binary exits instead.
func (r *RR) Stop() {
	_ = r.s.StopBgp(context.Background(), &api.StopBgpRequest{})
	r.s.Stop()
}
